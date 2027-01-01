// Fork: Stop and a provider cut in either order. Real routes, queue, executor, Runner and store;
// the provider of the sandbox and the model are stand-ins. Each task has its own agent and box.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect, vi } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, issues, nativeRunFinalizations, personStopReceipts, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { currentProcessStartedAtMs } from "../controller-process-identity.js";
import { settleCommittedResultNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { retryTransientLockContention } from "../transient-lock-contention.js";
import { nativeStatusReassessmentWork } from "./native-status-reassessment-work.js";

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

describeEmbeddedPostgres("a turn that its provider cuts off beside a person's Stop", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeAll(async () => { await currentProcessStartedAtMs(); });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const wait = { timeout: 60_000, interval: 100 };

  async function post(path: string, body = {}) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false } as never; next(); });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    const options = { pluginWorkerManager: t.pluginWorkerManager };
    app.use("/api", agentRoutes(t.db, options), issueTreeControlRoutes(t.db, options), issueRoutes(t.db, storage, options));
    app.use(errorHandler);
    const answer = await request(app).post(`/api/${path}`).send(body);
    expect(answer.status, answer.body?.error).toBeLessThan(300);
    return answer.status;
  }

  async function begin(elsewhere: boolean, stopAtReservation = false) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", elsewhere ? "true" : undefined);
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const other = elsewhere ? await t.otherServer() : undefined;
    await t.endlessTurns(true);
    if (stopAtReservation) await t.db.execute(sql.raw(`create or replace function wait_for_stop() returns trigger language plpgsql as $$
      begin for look in 1..600 loop
        exit when exists (select 1 from pg_stat_activity where wait_event_type = 'Lock' and query ~ 'personStop|"assignee_agent_id" from "issues"');
        perform pg_sleep(0.05); perform pg_stat_clear_snapshot(); end loop; return new; end $$;
      create or replace trigger wait_for_stop before update on heartbeat_runs for each row when (new.result_json ? 'firstTurnDispatchCommitted'
        and not coalesce(old.result_json, '{}') ? 'firstTurnDispatchCommitted') execute function wait_for_stop()`));
    const finished = t.say("Check March.", {}, other?.wakeup).then(async () => {
      if (!other) await t.drain();
    });
    let pressed: Promise<number> | undefined;
    if (stopAtReservation) {
      // The server reserves the first turn, and its write waits until the Stop waits behind it: for the run, or for the task with several servers.
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_stat_activity where wait_event = 'PgSleep'`)).length, wait).toBe(1);
      pressed = post(`heartbeat-runs/${(await t.runs())[0]!.id}/cancel`);
    }
    await expect.poll(async () => (await t.turns()).length, wait).toBe(1);
    if (stopAtReservation) await t.db.execute(sql`drop trigger wait_for_stop on heartbeat_runs`);
    const runId = (await t.runs())[0]!.id;
    const events = async (...types: string[]) => (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, types)))).length;
    await expect.poll(() => events("turn.started"), wait).toBeGreaterThan(0);
    await t.endlessTurns(false);
    return { runId, events, finished, other, pressed, stop: () => post(`heartbeat-runs/${runId}/cancel`) };
  }

  const queue = () => t.db.select({ reason: agentWakeupRequests.reason, status: agentWakeupRequests.status })
    .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));

  /** How the newest run stands. One that finds the box still being put away by the run before it comes again a minute later; the test doesn't wait
   * for that minute. */
  const newest = async () => {
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 300_000));
    return (await t.drain()).at(-1)?.status;
  };

  // Our own guard ends a turn whose conversation could not be saved in time. That run ends as cancelled too.
  for (const [where, by] of [["this server", "provider"], ["another server", "provider"], ["this server", "guard"], ["another server", "guard"]] as const) {
    boxIt.each([...by === "provider" ? ["as the first turn is reserved" as const] : [], "before the cut", "before acceptance", "as it is released"] as const)(`stays stopped: Stop %s (${where}${by === "guard" ? ", our own guard cuts" : ""})`, async when => {
      const { runId, events, finished, other, pressed: early, stop } = await begin(where === "another server", when === "as the first turn is reserved");
      const first = async () => (await t.runs())[0]!;
      if (early) {
        // The turn goes out, and the Stop's interrupt breaks it off.
        await t.cutTurn(by);
        expect([200, 202]).toContain(await early);
      } else if (when === "before the cut") {
        // The answer can come after the cut. Wait for the saved press, not for the response.
        const pressed = stop();
        await expect.poll(async () => (await first()).resultJson?.personStop, wait).toMatchObject({ userId: t.owner });
        await t.cutTurn(by);
        expect([200, 202]).toContain(await pressed);
      } else if (when === "before acceptance") {
        // Keep only the next writer waiting. Stop is a separate HTTP request and commits before the lock opens.
        await t.db.transaction(async tx => {
          // The event writer also takes the coordinator lock. Queue behind it, ahead of
          // acceptance, so the cut is visible and Stop can still find an empty result.
          const [owner] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
          let locked: Promise<unknown>;
          await t.db.execute(sql.raw(`create or replace function wait_on_cut() returns trigger language plpgsql as $$
            begin perform pg_advisory_xact_lock(78441); return new; end $$;
            create or replace trigger wait_on_cut after insert on heartbeat_run_events for each row
            when (new.event_type in ('turn.interrupted', 'turn.cancelled') and new.payload->'prpEvent'->>'turnId' is not null) execute function wait_on_cut()`));
          await t.db.transaction(async gate => {
            await gate.execute(sql`select pg_advisory_xact_lock(78441)`);
            await t.cutTurn(by);
            await expect.poll(async () => (await gate.execute(sql`select 1 from pg_locks where locktype = 'advisory'
              and objid = 78441 and not granted`)).length, wait).toBeGreaterThan(0);
            let acquired = false;
            locked = tx.execute(sql`select run_id from native_run_finalizations where run_id = ${runId} for update`).then(() => { acquired = true; });
            await expect.poll(async () => acquired || (await gate.execute(sql`select 1 where cardinality(pg_blocking_pids(${owner!.pid})) > 0`)).length > 0, wait).toBe(true);
          });
          await locked!;
          await expect.poll(() => events("turn.interrupted", "turn.cancelled"), wait).toBeGreaterThan(0);
          expect((await first()).status).toBe("running");
          expect((await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!.resultId).toBeNull();
          expect(await stop()).toBe(200);
        });
      } else {
        // The run has ended, and its release has read it and lets go of the task. It looks for a Stop only after that. Waiting here
        // holds no row that the end of the run still needs.
        let pressed!: Promise<number>;
        await heldWrites(t.db, "before update on issues for each row when (old.execution_run_id is not null and new.execution_run_id is null)", async waits => {
          await t.cutTurn(by);
          await waits();
          expect((await first()).status).toBe("cancelled");
          expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionRunId).toBe(runId);
          pressed = stop();
          await expect.poll(async () => (await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).length, wait).toBe(1);
        });
        expect(await pressed).toBe(200);
      }
      await finished;
      await t.heartbeat.drainActiveRunExecutions();
      // A Stop that reached the turn before the cut may already be written down as the cause.
      const { source } = (await first()).resultJson!.cancellation as { source: string };
      expect(when === "before the cut" ? ["unknown", "operator"] : ["unknown"]).toContain(source);
      expect(await queue()).toEqual([{ reason: "issue_commented", status: "cancelled" }]);
      expect(await t.runs()).toHaveLength(1);
      if (when === "before acceptance" || when === "as it is released") {
        expect(await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).toHaveLength(1);
      }
      if (by === "guard") {
        // Such a cut leaves the task with the board, unless the Stop is the cause. The server's own regular work then looks at the run again and
        // lets the task go.
        const looks = nativeStatusReassessmentWork(t.db);
        for (const entry of await looks.load({ companyId: t.companyId, issueId: t.issueId })) await looks.check(entry);
        // Another server does the same work. Where the two lock each other out, the database breaks one off, and the queue runs it again.
        await retryTransientLockContention(() => settleCommittedResultNativeTerminalHolds(t.db, new Date()), 3);
        expect({ source, holds: (await t.holds()).map(hold => hold.status) }).toEqual({ source, holds: source === "unknown" ? ["resolved"] : [] });
      }
      // Two later passes over this task must neither run it nor leave work queued.
      for (let pass = 0; pass < 2; pass++) {
        await t.db.execute(sql`update heartbeat_runs set created_at = created_at - interval '11 minutes', started_at = started_at - interval '11 minutes',
          finished_at = finished_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes' where id = ${runId}`);
        await t.db.execute(sql`update issues set created_at = created_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes' where id = ${t.issueId}`);
        expect(await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId }))
          .toMatchObject({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" } });
        expect(await queue()).toHaveLength(1);
      }
      // With the Stop as the cause it was an ordinary Stop, and this test has nothing of its own to say about what follows.
      if (source === "operator") return;
      if (when === "as it is released") {
        await post(`issues/${t.issueId}/retry`, { observedRunId: runId, idempotencyKey: randomUUID() });
      } else {
        await t.say("And April.", {}, other?.wakeup);
      }
      await expect.poll(newest, wait).toBe("succeeded");
      const turns = await t.turns();
      expect(turns.map(({ thread, before }) => ({ thread, before }))).toEqual([
        { thread: turns[0]!.thread, before: 0 }, { thread: turns[0]!.thread, before: 1 },
      ]);
      if (when !== "as it is released") expect(await t.heard("And April.")).toBe(1);
    }, 300_000);
  }

  // The server has looked for a Stop already, and writes its own restart of the work. The Stop that comes now takes that back.
  const moments = {
    "as the restart is written": "before insert on agent_wakeup_requests for each row when (new.reason = 'issue_continuation_needed')",
    "as a server takes the restart": "before update on heartbeat_runs for each row when (old.status = 'queued' and new.status = 'running' and new.retry_of_run_id is not null)",
    "as the restart waits in line": null,
    "as the restart is at work": null,
  };
  for (const where of ["this server", "another server"] as const) for (const [when, next] of [
    ["as the restart is written", "message"], ["as the restart is written", "Retry"], ["as the restart is written", "message at once"],
    ...where === "this server" ? [["as the restart waits in line", "message"], ["as the restart waits in line", "Retry"]] as const : [],
    ["as a server takes the restart", "message"], ["as the restart is at work", "message"],
  ] as const) boxIt(`takes the restart back: Stop ${when}, then a ${next} (${where})`, async () => {
    const { runId, finished, other, stop } = await begin(where === "another server"), held = moments[when];
    const begun = when === "as the restart is at work" ? 2 : 1;
    let pressed!: Promise<number>, said: Promise<unknown> | undefined;
    if (held) await heldWrites(t.db, held, async waits => {
      await t.cutTurn();
      await waits();
      if (when === "as the restart is written") expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionRunId).toBe(runId);
      pressed = stop();
      await expect.poll(async () => (await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).length, wait).toBe(1);
      if (next === "message at once") {
        const waiting = async () => (await t.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock'`)).length, before = await waiting();
        said = t.say("And April.", {}, other?.wakeup);
        await expect.poll(waiting, wait).toBeGreaterThan(before);
      }
    });
    else if (when === "as the restart is at work") {
      await t.endlessTurns(true);
      await t.answersStop();
      await t.cutTurn();
      await expect.poll(async () => (await t.turns()).length, wait).toBe(begun);
      await t.endlessTurns(false);
      pressed = stop();
    } else {
      t.heartbeat.startTaskDrain();
      try {
        await t.cutTurn();
        await finished;
        expect(await queue()).toContainEqual({ reason: "issue_continuation_needed", status: "queued" });
        await (pressed = stop());
        expect(await queue()).not.toContainEqual(expect.objectContaining({ status: "queued" }));
      } finally { t.heartbeat.stopTaskDrain(); }
    }
    // At another server the interrupt of a turn can still be on its way: 202.
    expect(when === "as the restart is at work" ? [200, 202] : [200]).toContain(await pressed);
    await finished;
    await said;
    await t.drain();
    if (!said) {
      for (let pass = 0; pass < 2; pass++) {
        await t.db.execute(sql`update heartbeat_runs set created_at = created_at - interval '11 minutes', started_at = started_at - interval '11 minutes',
          finished_at = finished_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes' where agent_id = ${t.agentId}`);
        await t.db.execute(sql`update issues set created_at = created_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes' where id = ${t.issueId}`);
        expect(await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId }))
          .toMatchObject({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" } });
        await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      }
      await t.drain();
      expect(await t.turns()).toHaveLength(begun);
      if (next === "Retry") await post(`issues/${t.issueId}/retry`, { observedRunId: runId, idempotencyKey: randomUUID() });
      else await t.say("And April.", {}, other?.wakeup);
    }
    await expect.poll(newest, wait).toBe("succeeded");
    await expect.poll(async () => (await t.turns()).length, wait).toBe(begun + 1);
    const turns = await t.turns();
    expect(turns.map(({ thread, before }) => ({ thread, before }))).toEqual(turns.map((_, before) => ({ thread: turns[0]!.thread, before })));
    if (next !== "Retry") expect(await t.heard("And April.")).toBe(1);
  }, 300_000);

  // A message joins a restart that waits. The Stop gives back what was written before it, and leaves the turn to what was written after.
  boxIt.each(["before the press", "after the press", "after the press, and waits for a turn of its own"] as const)("keeps to the order of Stop and message: written %s", async when => {
    const { runId, finished, stop } = await begin(false);
    let said!: Awaited<ReturnType<typeof t.say>>;
    const joins: typeof t.heartbeat.wakeup = (agentId, wake) => t.heartbeat.wakeup(agentId, { ...wake, allowRunCoalescing: when.endsWith("own") ? false : undefined });
    t.heartbeat.startTaskDrain();
    try {
      await t.cutTurn();
      await finished;
      if (when === "before the press") {
        said = await t.say("And April.", {}, joins);
        expect(await stop()).toBe(200);
      } else {
        let pressed!: Promise<number>;
        await heldWrites(t.db, "before insert on person_stop_receipts for each row", async waits => {
          pressed = stop();
          await waits();
          await t.say("And April.", {}, joins);
        });
        expect(await pressed).toBe(200);
      }
      expect(await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).toHaveLength(1);
    } finally { t.heartbeat.stopTaskDrain(); }
    await t.drain();
    const taken = (await t.runs())[1]!;
    if (when === "before the press") expect(taken).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { personStop: { returned: [said.id.toLowerCase()] } } });
    expect(await t.heard("And April.")).toBe(when === "before the press" ? 0 : 1);
    expect(await t.turns()).toHaveLength(when === "before the press" ? 1 : 2);
  }, 300_000);

  boxIt("leaves the turn of a message alone that was written after the press and has begun with the restart", async () => {
    const { finished, stop } = await begin(false);
    await t.answersStop();
    let pressed!: Promise<number>, going!: Promise<unknown>;
    t.heartbeat.startTaskDrain();
    try {
      await t.cutTurn();
      await finished;
      await t.endlessTurns(true);
      await heldWrites(t.db, "before insert on person_stop_receipts for each row", async waits => {
        pressed = stop();
        await waits();
        await t.say("And April.");
        t.heartbeat.stopTaskDrain();
        going = t.drain();
        await expect.poll(async () => (await t.turns()).length, wait).toBe(2);
      });
      expect(await pressed).toBe(200);
    } finally { t.heartbeat.stopTaskDrain(); }
    const begun = (await t.runs())[1]!;
    expect({ status: begun.status, stopped: begun.resultJson?.personStop }).toEqual({ status: "running", stopped: undefined });
    expect(await t.heard("And April.")).toBe(1);
    // It goes on until the person stops this one.
    await t.endlessTurns(false);
    await post(`heartbeat-runs/${begun.id}/cancel`);
    await going;
    expect(await t.turns()).toHaveLength(2);
  }, 300_000);

  boxIt("resumes a task Pause even though it left a Stop mark", async () => {
    const { finished } = await begin(false);
    await t.answersStop();
    const path = `issues/${t.issueId}/tree-holds`;
    expect(await post(path, { mode: "pause" })).toBe(201);
    await finished;
    expect(await t.runs()).toMatchObject([{ resultJson: { treeHoldTurnStop: expect.anything(), personStop: expect.anything() } }]);
    expect(await post(path, { mode: "resume" })).toBe(200);
    await expect.poll(async () => (await t.drain()).map(run => run.status), wait).toEqual(["succeeded", "succeeded"]);
    expect(await t.turns()).toHaveLength(2);
  }, 300_000);

  boxIt("takes the work up again when nobody pressed Stop", async () => {
    const { finished } = await begin(false);
    await t.cutTurn();
    await finished;
    expect(await queue()).toContainEqual(expect.objectContaining({ reason: "issue_continuation_needed" }));
    expect((await t.drain()).map(run => run.status)).toEqual(["cancelled", "succeeded"]);
  }, 300_000);
});
