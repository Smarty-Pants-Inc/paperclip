// Fork: a run falls, and its server writes that down first and the task's saved session a little later. Somebody can have reset the
// sessions in between, or a later run's session can stand there. The fallen run put its old conversation back over both. Real
// queue, worker, PostgreSQL, object store, executor and Runner; the sandbox provider and the model are stand-ins, and a lock in the
// database makes the time between the two writes long.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agentTaskSessions, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const LATE = 5450545;

describeEmbeddedPostgres("a fallen run that writes the task's session late", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; // Each case sets it for its own server.
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  const shares = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  let release = () => {};
  afterEach(async () => { release(); await t?.close(); if (shares === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = shares; });

  const pointer = async () => (await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)))
    .map(row => ({ conversation: row.sessionParamsJson?.sessionId ?? null, writer: row.lastRunId }));
  /** The server's own passes, until this is so. It doesn't wait for a run that is still held. */
  async function until(what: string, so: () => Promise<boolean>) {
    for (let minutes = 0, end = Date.now() + 150_000; !await so(); minutes += 5) {
      if (Date.now() > end) throw new Error(`never: ${what} ${JSON.stringify((await t.runs()).map(run => [run.id.slice(0, 8), run.status, run.errorCode]))}`);
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeQueuedRuns();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  }

  /** One answered message. The Runner of the next one dies in its turn, for good. The task is free, and its session isn't written yet. */
  async function fallen() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).some(row => row.status === "current"), { timeout: 60_000 }).toBe(true);
    await t.holdNextTurn();
    await t.say("Check April too.");
    const fell = (await t.runs())[1]!;
    await expect.poll(() => t.heard("Check April too."), { timeout: 60_000 }).toBe(1);
    t.boxes.values().next().value!.halt();
    await t.drain();
    // The first write after the run is written down as failed waits for this lock.
    await t.db.execute(sql.raw(`create or replace function zz_late() returns trigger language plpgsql as $$ begin
      if new.id = '${fell.wakeupRequestId}' and new.status = 'failed' then perform pg_advisory_xact_lock(${LATE}); end if; return new; end $$`));
    await t.db.execute(sql.raw("create or replace trigger zz_late before update on agent_wakeup_requests for each row execute function zz_late()"));
    const free = new Promise<void>(resolve => { release = resolve; });
    await new Promise<void>(taken => void t.db.transaction(async tx => { await tx.execute(sql.raw(`select pg_advisory_xact_lock(${LATE})`)); taken(); await free; }));
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, fell.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await until("the fallen run is written down, and the task's session isn't yet", async () => [...await t.db.execute(sql.raw(`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and objid = ${LATE} and not granted`))].length > 0);
    expect((await t.runs())[1]!.status).toBe("failed");
    return { first: first!, fell, over: async () => { release(); await t.heartbeat.drainActiveRunExecutions(); } };
  }

  boxIt.each(["", "true"])("the session of a run that started later stays the task's (shared work: %s)", async shared => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = shared;
    const { first, fell, over } = await fallen();
    // What another server writes whose run of this task started meanwhile.
    const { companyId, agentId, issueId, nativeIssueId, runtimeMode } = fell, conversation = randomUUID();
    const [later] = await t.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId, runtimeMode, status: "succeeded",
      startedAt: new Date(fell.startedAt!.getTime() + 1), finishedAt: new Date(), contextSnapshot: { issueId } }).returning();
    await t.db.update(agentTaskSessions).set({ sessionParamsJson: { sessionId: conversation }, lastRunId: later!.id }).where(eq(agentTaskSessions.taskKey, t.issueId));
    await over();
    expect(conversation).not.toBe(first.nativeSessionId);
    expect(await pointer()).toEqual([{ conversation, writer: later!.id }]);
  }, 420_000);

  boxIt.each(["", "true"])("sessions that somebody reset stay reset (shared work: %s)", async shared => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = shared;
    const { over } = await fallen();
    await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    expect(await pointer()).toEqual([]);
    await over();
    expect(await pointer()).toEqual([]);
  }, 420_000);

  boxIt.each(["", "true"])("with nobody after it, it keeps its conversation for the task (shared work: %s)", async shared => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = shared;
    const { first, fell, over } = await fallen();
    await over();
    expect(await pointer()).toEqual([{ conversation: first.nativeSessionId, writer: fell.id }]);
  }, 420_000);
});
