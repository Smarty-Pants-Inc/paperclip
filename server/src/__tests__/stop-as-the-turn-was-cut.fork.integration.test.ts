// Fork: a person presses Stop on a run, and its provider has just cut the turn off by itself. The run ends as cancelled, by nobody. The regular pass
// over assigned work must not take that work up again: a person has stopped it. The records are the ones that the board's Stop route leaves then.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRunEvents, heartbeatRuns, personStopReceipts, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

/** Stops the server in the middle of a transaction of its own: each write that matches waits in the database until `meanwhile` is over.
 * `write` is the head of a trigger for each row. `waits` says when such a write stands there. */
async function heldWrites(db: Db, write: string, meanwhile: (waits: () => Promise<void>) => Promise<void>) {
  await db.execute(sql.raw(`create or replace function wait_for_test() returns trigger language plpgsql as $$
    begin perform pg_advisory_xact_lock(78442); return new; end $$; create trigger wait_for_test ${write} execute function wait_for_test()`));
  try {
    await db.transaction(async gate => {
      await gate.execute(sql`select pg_advisory_xact_lock(78442)`);
      await meanwhile(() => expect.poll(async () => (await gate.execute(sql`select 1 from pg_locks where locktype = 'advisory'
        and objid = 78442 and not granted`)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0));
    });
  } finally { await db.execute(sql.raw(`drop trigger wait_for_test on ${/ on (\w+)/.exec(write)![1]}`)); }
}

describeAttentionEmbeddedPostgres("a Stop that met the end of a turn which its provider cut off", () => {
  const h = createAttentionServiceHarness();
  const pressedAt = () => new Date(Date.now() - 10 * 60_000).toISOString(), person = "person-who-stopped", attemptId = randomUUID();
  const cut = () => ({ cancellation: { reason: "Execution stopped without a recorded cancellation request: Native session cancelled", source: "unknown",
    expected: false, initiator: { type: "system" }, recordedAt: pressedAt() } });
  let count = 0;

  function stop(companyId: string, runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: person, companyIds: [companyId], isInstanceAdmin: true } as never; next(); });
    app.use("/api", agentRoutes(h.db));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
  }

  async function liveRun(kind = "pi_rpc") {
    const { companyId, workerId } = await h.seedCompany("FAIL");
    const issueId = await h.insertIssue({ companyId, identifier: "FAIL-1", title: "Live turn", status: "in_progress", assigneeAgentId: workerId });
    const runId = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "automation",
      status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind } } }, contextSnapshot: { issueId } });
    return { companyId, workerId, runId, issueId };
  }

  /** What the server writes when it releases a run that was cut off: its own restart of the work, which waits for its place. */
  async function restart(tx: Pick<typeof h.db, "insert">, { companyId, workerId, runId, issueId }: Awaited<ReturnType<typeof liveRun>>) {
    const wakeupRequestId = randomUUID(), id = randomUUID();
    await tx.insert(agentWakeupRequests).values({ id: wakeupRequestId, companyId, agentId: workerId, source: "automation", triggerDetail: "system",
      reason: "issue_continuation_needed", payload: { issueId, retryOfRunId: runId }, status: "queued", requestedByActorType: "system", runId: id });
    await tx.insert(heartbeatRuns).values({ id, companyId, agentId: workerId, invocationSource: "automation", triggerDetail: "system", status: "queued",
      wakeupRequestId, retryOfRunId: runId, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" } });
    return id;
  }

  it.each([false, true])("records Stop if cancellation commits between the route read and admission (cross-process: %s)", async cross => {
    const { companyId, runId, workerId } = await liveRun();
    await h.db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: workerId, seq: 1, eventType: "turn.interrupted" });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", cross ? "true" : undefined);
    try {
      let pressed!: Promise<number>;
      await h.db.transaction(async tx => {
        await tx.update(heartbeatRuns).set({ status: "cancelled", resultJson: cut(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        // The request still sees running. Let cancellation commit once the press is waiting on this row.
        pressed = stop(companyId, runId).then(response => response.status);
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length,
          { timeout: 20_000 }).toBeGreaterThan(0);
      });
      expect(await pressed).toBe(200);
      expect(await h.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).toHaveLength(1);
    } finally { vi.unstubAllEnvs(); }
  });

  it.each([["pi_rpc", false], ["pi_rpc", true], ["codex", false], ["codex", true]] as const)(
    "takes back a restart that was written between the route read and admission (%s, cross-process: %s)", async (kind, cross) => {
    const live = await liveRun(kind), { companyId, runId } = live;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", cross ? "true" : undefined);
    const heartbeat = heartbeatService(h.db);
    heartbeat.startTaskDrain();
    try {
      let pressed!: Promise<number>, next!: string;
      await h.db.transaction(async tx => {
        await tx.update(heartbeatRuns).set({ status: "cancelled", resultJson: cut(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        pressed = stop(companyId, runId).then(response => response.status);
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length,
          { timeout: 20_000 }).toBeGreaterThan(0);
        next = await restart(tx, live);
      });
      expect(await pressed).toBe(200);
      expect(await h.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, next))).toEqual([{ status: "cancelled" }]);
      expect(await h.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
        .toEqual([{ status: "cancelled" }]);
    } finally { heartbeat.stopTaskDrain(); vi.unstubAllEnvs(); }
  });

  it("has the receipt of the Stop on the restart the moment that is taken back", async () => {
    const live = await liveRun(), { companyId, runId } = live;
    await h.db.update(heartbeatRuns).set({ status: "cancelled", resultJson: cut(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const next = await restart(h.db, live), heartbeat = heartbeatService(h.db);
    let pressed!: Promise<number>;
    heartbeat.startTaskDrain();
    try {
      // The restart has ended, and nothing of what follows is written yet. A server that fell here, or another one that looks now, finds the Stop.
      await heldWrites(h.db, "before insert on heartbeat_run_events for each row when (new.payload->>'reason' = 'recovery_no_longer_needed')", async waits => {
        pressed = stop(companyId, runId).then(response => response.status);
        await waits();
        expect(await h.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, next))).toEqual([{ status: "cancelled" }]);
        expect(await h.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, next))).toHaveLength(1);
      });
      expect(await pressed).toBe(200);
    } finally { heartbeat.stopTaskDrain(); }
  });

  it("gives back a pending claim even if the receipt write fails", async () => {
    const { companyId, runId } = await liveRun();
    // Fail the SQL statement itself, even when its SELECT would find no cancelled row.
    await h.db.execute(sql`create function reject_receipt() returns trigger language plpgsql as $$
      begin raise exception 'receipt unavailable'; end $$`);
    await h.db.execute(sql`create trigger reject_receipt before insert on person_stop_receipts for each statement execute function reject_receipt()`);
    try {
      expect((await stop(companyId, runId)).status).toBe(500);
      const [run] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run?.status).toBe("running");
      expect(run?.resultJson?.personStop).toBeUndefined();
    } finally {
      await h.db.execute(sql`drop trigger reject_receipt on person_stop_receipts`);
      await h.db.execute(sql`drop function reject_receipt()`);
    }
  });

  it("keeps a press while the local interrupt is still settling", async () => {
    const personStop = { requestedAt: pressedAt(), userId: person, pending: [randomUUID()] };
    expect(await pass("cancelled", { ...cut(), personStop })).toMatchObject({ verdict: { reason: "user_stop" }, woken: 0 });
  });

  it("does not turn a task Pause into a permanent Stop", async () => {
    const pause = { personStop: { requestedAt: pressedAt(), userId: person }, treeHoldTurnStop: { holdId: randomUUID() } };
    expect(await pass("cancelled", { ...cut(), ...pause })).toMatchObject({ verdict: { kind: "violation" }, woken: 1 });
  });

  /** What the pass does with a task whose last run ended like this, three minutes and more ago. `press`: a person presses Stop before it, or
   * while it has found the task without work already and is about to wake the agent. */
  async function pass(status: string, result: Record<string, unknown>, receipt = false, press: boolean | "meanwhile" = false) {
    const prefix = `P${++count}`, { companyId, workerId } = await h.seedCompany(prefix);
    const owner = randomUUID();
    await h.db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await h.db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", membershipRole: "owner", status: "active" });
    await h.db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const issueId = await h.insertIssue({ companyId, identifier: `${prefix}-1`, title: "Stopped work", status: "in_progress", assigneeAgentId: workerId });
    const ended = new Date(Date.now() - 10 * 60_000), runId = randomUUID();
    await h.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "automation", status, runtimeMode: "native", nativeIssueId: issueId,
      errorCode: status === "cancelled" ? "cancelled" : null, startedAt: new Date(ended.getTime() - 60_000), finishedAt: ended, createdAt: new Date(ended.getTime() - 60_000),
      contextSnapshot: { issueId, taskId: issueId }, resultJson: result });
    if (receipt) await h.db.insert(personStopReceipts).values({ runId });
    if (press === true) {
      const answer = await stop(companyId, runId);
      expect(answer.status, answer.body?.error).toBe(200);
    }
    const heartbeat = heartbeatService(h.db), check = () => heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
    let checked!: ReturnType<typeof check>, pressed: Promise<number> | undefined;
    heartbeat.startTaskDrain();
    try {
      if (press !== "meanwhile") checked = check();
      else await heldWrites(h.db, "before insert on activity_log for each row when (new.action = 'issue.continued_automatically')", async waits => {
        checked = check();
        await waits();
        pressed = stop(companyId, runId).then(response => response.status);
        await expect.poll(async () => (await h.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).length, { timeout: 20_000 }).toBe(1);
      });
      await checked;
      if (pressed) expect(await pressed).toBe(200);
    } finally { heartbeat.stopTaskDrain(); }
    const wakes = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect((await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe(status);
    return { verdict: (await checked)?.verdict, woken: wakes.filter(wake => wake.status !== "cancelled").length };
  }

  it.each([
    ["one server, the Stop held for a turn that didn't come", { personStop: { requestedAt: pressedAt(), userId: person }, personStopHeld: { pressedAt: pressedAt(), userId: person } }],
    ["one server, the Stop came after the result", { personStop: { requestedAt: pressedAt(), userId: person, afterResult: true } }],
    ["the Stop found no turn any more and left its receipt", {}, true],
    ["several servers, the Stop's interrupt found no turn any more", { personStopAttempts: [{ attemptId, turnId: "turn-1", state: "no_turn" }],
      personStopPresses: [{ pressId: randomUUID(), userId: person, pressedAt: pressedAt(), requestId: null, target: "turn", attemptId }] }],
  ] as [string, Record<string, unknown>, boolean?][])("leaves the work stopped: %s", async (_name, stop, receipt) => {
    expect(await pass("cancelled", { ...cut(), ...stop }, receipt)).toEqual({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" }, woken: 0 });
  });

  it("leaves the work stopped: the Stop reached the server just after the run had ended", async () => {
    expect(await pass("cancelled", cut(), false, true)).toEqual({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" }, woken: 0 });
  });

  it("leaves the work stopped: the Stop came when the pass had found the task without work already", async () => {
    expect(await pass("cancelled", cut(), false, "meanwhile")).toMatchObject({ woken: 0 });
  });

  it.each([
    ["nobody pressed Stop", "cancelled", cut()],
    ["messages of an earlier Stop came back, and that is no Stop", "cancelled", { ...cut(), personStop: { requestedAt: pressedAt(), userId: person, pending: [], returned: [randomUUID()] } }],
    ["the turn ended as it should, and the press found no turn", "succeeded", {}, true],
  ] as [string, string, Record<string, unknown>, boolean?][])("goes on as before: %s", async (_name, status, result, receipt) => {
    // After a turn that ended well the pass has another way to go on, not this wake.
    expect(await pass(status, result, receipt, status === "succeeded")).toMatchObject({ verdict: { kind: "violation" }, woken: status === "cancelled" ? 1 : 0 });
  });
});
