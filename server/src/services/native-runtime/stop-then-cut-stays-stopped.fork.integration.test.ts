// Fork: Stop and a provider cut in either order. Real routes, queue, executor, Runner and store;
// the provider of the sandbox and the model are stand-ins. Each task has its own agent and box.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect, vi } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, issues, nativeRunFinalizations, personStopReceipts } from "@paperclipai/db";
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
import { nativeStatusReassessmentWork } from "./native-status-reassessment-work.js";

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

  // Our own guard ends a turn whose conversation could not be saved in time. That run ends as cancelled too.
  for (const [where, by] of [["this server", "provider"], ["another server", "provider"], ["this server", "guard"], ["another server", "guard"]] as const) {
    boxIt.each([...by === "provider" ? ["as the first turn is reserved" as const] : [], "before the cut", "before acceptance", "before release"] as const)(`stays stopped: Stop %s (${where}${by === "guard" ? ", our own guard cuts" : ""})`, async when => {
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
      } else {
        // Keep only the next writer waiting. Stop is a separate HTTP request and commits before the lock opens.
        await t.db.transaction(async tx => {
          if (when === "before acceptance") {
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
          } else {
            await tx.execute(sql`select id from agent_wakeup_requests where run_id = ${runId} for update`);
            await t.cutTurn(by);
            await expect.poll(async () => (await first()).status, wait).toBe("cancelled");
            expect((await tx.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionRunId).toBe(runId);
          }
          expect(await stop()).toBe(200);
        });
      }
      await finished;
      await t.heartbeat.drainActiveRunExecutions();
      expect((await first()).resultJson?.cancellation).toMatchObject({ source: "unknown" });
      expect(await queue()).toEqual([{ reason: "issue_commented", status: "cancelled" }]);
      expect(await t.runs()).toHaveLength(1);
      if (when === "before acceptance" || when === "before release") {
        expect(await t.db.select().from(personStopReceipts).where(eq(personStopReceipts.runId, runId))).toHaveLength(1);
      }
      if (by === "guard") {
        // Such a cut leaves the task with the board. The server's own regular work then looks at the run again and lets the task go.
        const looks = nativeStatusReassessmentWork(t.db);
        for (const entry of await looks.load({ companyId: t.companyId, issueId: t.issueId })) await looks.check(entry);
        await settleCommittedResultNativeTerminalHolds(t.db, new Date());
        expect((await t.holds()).map(hold => hold.status)).toEqual(["resolved"]);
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
      if (when === "before release") {
        await post(`issues/${t.issueId}/retry`, { observedRunId: runId, idempotencyKey: randomUUID() });
      } else {
        await t.say("And April.", {}, other?.wakeup);
      }
      await expect.poll(async () => (await t.drain()).map(run => run.status), wait).toEqual(["cancelled", "succeeded"]);
      const turns = await t.turns();
      expect(turns.map(({ thread, before }) => ({ thread, before }))).toEqual([
        { thread: turns[0]!.thread, before: 0 }, { thread: turns[0]!.thread, before: 1 },
      ]);
      if (when !== "before release") expect(await t.heard("And April.")).toBe(1);
    }, 300_000);
  }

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
