// Fork: a check that the agent booked in an earlier turn is no reason to stand still after a later turn was cut off without anybody's order.
// Real queue, worker, PostgreSQL, Runner and the server's own passes; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, desc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { activityLog, approvals, completionContracts, heartbeatRunEvents, issueApprovals, issues, nativeRunFinalizations, personStopReceipts, statusDecisions } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { projectCommittedRun } from "./native-run-projection.js";

describeEmbeddedPostgres("a turn that is cut off without anybody's order, on a task with a check booked before", () => {
  const fixture = nativeRestartFixture(), boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopWork = async () => {};
  afterEach(async () => { await t?.releaseAnswer(); await stopWork(); stopWork = async () => {}; await t?.close(); });
  const startWork = async () => { stopWork = await startServerWorkers({ ...t, settleNativeHolds: true }); };
  const inHours = (hours: number) => new Date(Date.now() + hours * 60 * 60_000).toISOString();
  const bookedFor = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.monitorNextCheckAt?.toISOString();
  const statuses = async () => (await t.runs()).map(run => run.status);
  const turnsBegun = (turns: number) => expect.poll(async () => (await t.turns()).length, { timeout: 5 * 60_000 }).toBe(turns);
  /** The agent books a check in its running turn, by its own tool. */
  async function books(nextCheckAt: string) {
    await t.calls("set_task_monitor", { idempotencyKey: randomUUID(), monitor: { nextCheckAt, notes: "Look at the March file again." } });
    await expect.poll(bookedFor, { timeout: 30_000 }).toBe(nextCheckAt);
  }
  /** The running turn says that it waits for its check, and ends. */
  async function endsInOrder() {
    const [contract] = await t.db.select().from(completionContracts).where(eq(completionContracts.issueId, t.issueId)).orderBy(desc(completionContracts.revision)).limit(1);
    const { criteria } = contract!.contractJson as { criteria: { id: string }[] };
    await t.releaseAnswer({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "I look again later.",
      completionClaim: { contractRevision: String(contract!.revision), objectiveSatisfied: false, criteria: criteria.map(({ id }) => ({ criterionId: id, status: "unknown", evidenceRefs: [] })),
        remainingWork: [{ description: "Look at the March file again", blocksCompletion: true }] },
      continuation: { kind: "monitor", summary: "Wait for the booked check", idempotencyKey: "wait" }, evidence: [], verification: [], artifacts: [], attentionRequests: [] });
  }
  async function firstTurnBooksCheck() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const nextCheckAt = inHours(3);
    await t.waitForInput();
    const ended = t.wake();
    await turnsBegun(1);
    await books(nextCheckAt);
    await endsInOrder();
    await ended;
    expect(await statuses()).toEqual(["succeeded"]);
    expect(await bookedFor()).toBe(nextCheckAt);
    await startWork();
    return nextCheckAt;
  }
  /** A person writes, and the provider cuts the answering turn off in the middle. Form A: the turn's executor writes the end down. Form B: the pass
   * that repairs ended runs from their saved result comes first. Blocking the task calls for a new look at the saved result. */
  async function cutTurn(form: "A" | "B", during?: (runId: string) => Promise<void>) {
    await t.cutNextTurn("cancelled");
    await t.waitForInput();
    await t.say("Check April too.");
    await turnsBegun(2);
    const run = (await t.runs())[1]!;
    const { id } = run;
    await during?.(id);
    await t.releaseAnswer();
    if (form === "B") await vi.waitUntil(async () => {
      const [coordinator] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id));
      if (coordinator?.phase === "committed") await projectCommittedRun({ db: t.db, run, coordinator });
      return coordinator?.phase === "committed";
    }, { timeout: 60_000, interval: 1 });
    const cut = await vi.waitUntil(async () => {
      const ended = (await t.runs())[1]!;
      return ended.status === "cancelled" ? ended : undefined;
    }, { timeout: 60_000 });
    // Release blocked the task. Observe the new decision and the settlement without doing either job in this poll.
    await expect.poll(async () => {
      const [decision] = await t.db.select({ reason: statusDecisions.reasonCode, state: statusDecisions.applicationState })
        .from(nativeRunFinalizations).innerJoin(statusDecisions, eq(statusDecisions.id, nativeRunFinalizations.decisionId))
        .where(eq(nativeRunFinalizations.runId, id));
      const holds = (await t.holds()).map(({ status, cause, evidence }) => ({ status, cause, runId: evidence.runId }));
      return { decision, holds };
    }, { timeout: 60_000 }).toEqual({
      decision: { reason: "prior_status_terminal_preserved", state: "applied" },
      holds: [{ status: "resolved", cause: "native_continuation_requires_reconciliation", runId: id }],
    });
    expect(await t.db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, id)))
      .toContainEqual({ reason: "cancellation_run_only" });
    return cut!;
  }
  /** The server starts again after this time, and looks at the task as it stands then. */
  async function later(ms: number) {
    await stopWork();
    await advanceStoredTimeBesideWork(t.db, ms);
    await startWork();
  }

  boxIt.each(["A", "B"] as const)("goes on by itself in the same conversation, once, and the check comes at its hour (form %s)", async form => {
    const nextCheckAt = await firstTurnBooksCheck();
    const cut = await cutTurn(form);
    expect([cut.status, cut.errorCode, cut.resultJson?.cancellation]).toEqual(form === "A"
      ? ["cancelled", "cancelled", expect.objectContaining({ expected: false })] : ["cancelled", null, undefined]);
    await t.waitForInput();
    await later(0);
    await turnsBegun(3);
    await endsInOrder();
    await expect.poll(statuses, { timeout: 60_000 }).toEqual(["succeeded", "cancelled", "succeeded"]);
    const [first, , next] = await t.runs();
    expect(next).toMatchObject({ nativeSessionId: first!.nativeSessionId, contextSnapshot: { source: "issue.assigned_work_invariant" } });
    expect(await bookedFor()).toBe(nextCheckAt);
    await t.heartbeat.tickIssueMonitors(new Date(nextCheckAt));
    await expect.poll(async () => (await t.runs()).slice(2).map(run => run.contextSnapshot?.wakeReason), { timeout: 60_000 }).toEqual(["issue_continuation_needed", "issue_monitor_due"]);
  }, 900_000);

  /** What a person or the agent did in the cut turn, or just after it. */
  type Wait = "approval" | "agent_paused";
  const reasonsToWait: Record<string, { wait?: Wait; during?: (runId: string) => Promise<void>; after?: (runId: string) => Promise<unknown> }> = {
    // The turn has ended, and its result isn't saved yet. That takes some 30 ms; here the database is slow just then.
    "a person's Stop as the turn had just ended": { during: async runId => {
      await t.db.execute(sql`create function slow_then() returns trigger language plpgsql as $$ begin perform pg_sleep(3); return new; end $$`);
      await t.db.execute(sql`create trigger slow_then before insert on heartbeat_run_events for each row when (new.event_type = 'run.result.accepted') execute function slow_then()`);
      await t.releaseAnswer();
      await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).map(row => row.eventType),
        { timeout: 60_000, interval: 20 }).toContain("turn.cancelled");
      await personAsks("post", `heartbeat-runs/${runId}/cancel`);
      await t.db.execute(sql`drop function slow_then() cascade`);
    } },
    "a person's Stop after the turn": { after: runId => personAsks("post", `heartbeat-runs/${runId}/cancel`) },
    "an open approval": { wait: "approval", after: async () => {
      const [approval] = await t.db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval", requestedByAgentId: t.agentId, payload: {} }).returning();
      await t.db.insert(issueApprovals).values({ companyId: t.companyId, issueId: t.issueId, approvalId: approval!.id });
    } },
    "a pause of the agent": { wait: "agent_paused", after: () => personAsks("post", `agents/${t.agentId}/pause`) },
    "a check that the agent booked in the cut turn": { during: () => books(inHours(2)) },
    "a check that a person booked after the cut": { after: () => personAsks("patch", `issues/${t.issueId}`,
      { status: "in_progress", executionPolicy: { stages: [], monitor: { nextCheckAt: inHours(2), notes: "Look then.", scheduledBy: "board" } } }) },
  };
  /** The board's own routes, as the signed-in person. */
  async function personAsks(method: "post" | "patch", path: string, body = {}) {
    const actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true };
    const app = express().use(express.json(), (req, _res, next) => { Object.assign(req, { actor }); next(); })
      .use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }), issueRoutes(t.db, {} as never));
    const answer = await request(app)[method](`/api/${path}`).send(body);
    expect(answer.status, answer.text).toBeLessThan(300);
  }
  async function stillWaiting(reason?: Wait) {
    const check = await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    expect(check?.verdict).toEqual(reason ? { kind: "ok", clause: "waiting", reason }
      : { kind: "ok", clause: "pending_intent", intent: "scheduled_monitor" });
    await vi.waitUntil(async () => (await t.runs()).length > 2, { timeout: 20_000 }).catch(() => undefined);
    expect(await statuses()).toEqual(["succeeded", "cancelled"]);
  }
  boxIt.each(Object.keys(reasonsToWait))("starts nothing after %s", async reason => {
    await firstTurnBooksCheck();
    const cut = await cutTurn("A", reasonsToWait[reason]!.during);
    await reasonsToWait[reason]!.after?.(cut.id);
    await later(5 * 60_000);
    await stillWaiting(reasonsToWait[reason]!.wait);
  }, 600_000);

  /** The transaction that writes the end is held open until the Stop waits for it: the route still reads the run as running, and finds it over. */
  async function stopWhileTheEndIsSaved(runId: string) {
    await t.db.execute(sql`create function hold_end() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(4711); return new; end $$`);
    await t.db.execute(sql`create trigger hold_end after update on heartbeat_runs for each row when (old.status = 'running' and new.status = 'cancelled') execute function hold_end()`);
    const waitsFor = (pid: unknown, since: unknown) => vi.waitUntil(async () => [...await t.db.execute(sql`select pid from pg_stat_activity
      where query_start > ${since}::timestamptz and ${pid}::int = any(pg_blocking_pids(pid))`)][0]?.pid, { timeout: 60_000, interval: 20 });
    let pressed: Promise<void> | undefined;
    await t.db.transaction(async tx => {
      const [test] = [...await tx.execute(sql`select pg_backend_pid() as pid, now()::text as at, pg_advisory_xact_lock(4711)`)];
      await t.releaseAnswer();
      const end = await waitsFor(test!.pid, test!.at);
      const [press] = [...await t.db.execute(sql`select clock_timestamp()::text as at`)];
      pressed = personAsks("post", `heartbeat-runs/${runId}/cancel`);
      await waitsFor(end, press!.at);
    });
    await pressed;
    await t.db.execute(sql`drop function hold_end() cascade`);
  }
  boxIt("starts nothing after a person's Stop while the turn's end is being saved, and answers the next message", async () => {
    await firstTurnBooksCheck();
    const cut = await cutTurn("A", stopWhileTheEndIsSaved);
    expect(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, cut.id), eq(activityLog.action, "heartbeat.cancelled"))), "the Stop came before the end was written").toEqual([]);
    expect(await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, cut.id)),
      "the Stop that waited for the run left a receipt").toHaveLength(1);
    await later(10 * 60_000);
    await stillWaiting();
    await t.say("Check May too.");
    await expect.poll(statuses, { timeout: 60_000 }).toEqual(["succeeded", "cancelled", "succeeded"]);
    const [first, , next] = await t.runs();
    expect([next!.nativeSessionId, await t.heard("Check May too.")]).toEqual([first!.nativeSessionId, 1]);
  }, 600_000);
});
