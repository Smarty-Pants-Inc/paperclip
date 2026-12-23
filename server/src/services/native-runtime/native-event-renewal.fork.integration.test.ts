import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import pino from "pino";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { controllerInstances, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { assertNativeEventOwnerLocks } from "../../__tests__/helpers/native-event-owner-lock.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import { holdOwnControllerInstanceForClaim } from "../controller-instance-lease.js";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch, RunEventOwnerLostError } from "../heartbeat-run-events.js";
import { renewNativeExecutionLeasesNow, renewNativeSessionExecutionLease, startNativeSessionExecutionLeaseRenewal } from "./native-execution-lease.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { retireNativeRunnerIncarnation } from "./native-runner-retirement.js";

describeEmbeddedPostgres("Remote owner during a stalled event write", () => {
  const fixture = nativeRestartFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); });
  afterEach(() => { vi.unstubAllEnvs(); });

  async function claimRun(label: string, existing?: Db) {
    const run = await fixture.seedRun(label, existing);
    const { companyId, agentId } = fixture.current;
    const { db, runId, issueId, native } = run;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace() } })
      .where(eq(heartbeatRuns.id, runId));
    const controller = await currentNativeControllerIdentity();
    await db.transaction(tx => holdOwnControllerInstanceForClaim(tx));
    const [claim] = await claimNativeRestartRecoveries({ db, controller, runIds: [runId], restartKind: "hard" });
    if (claim?.kind !== "bootstrap_incomplete") throw new Error(`Unexpected initial claim: ${claim?.kind}`);
    const owner = { authorityRunId: runId, bootId: controller.bootId, generation: claim.controllerGeneration };
    const lease = { db, companyId, issueId, runId, controller, leaseOwner: claim.leaseOwner, attempt: claim.providerAttempt };
    const event = (sourceSeq: number) => ({ companyId, agentId, runId, eventType: "harness.diagnostic", owner,
      nativeSource: { sourceInstanceId: native.runnerInstanceId, sourceEventId: randomUUID(), sourceSeq,
        protocolSchemaVersion: 1, canonicalPayload: { sourceSeq } } });
    return { run, lease, event, owner };
  }

  it("renews a gap writer in the same batch as a free run past its original deadline, while retirement still waits", async () => {
    const { run, lease, event, owner } = await claimRun("GAP");
    const { db, runId, issueId, native } = run;
    const { companyId, successor, runtimeRoot } = fixture.current;
    const other = await claimRun("FREE", db);
    const options = fixture.transportOptions(run, join(runtimeRoot, runId));
    const authority = new DurablePrpControlPlane({ stateDirectory: options.stateDirectory, identity: options.prpIdentity,
      expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: owner.bootId, authority });
    } finally { await authority.stop(); }
    const peer = () => claimNativeRestartRecoveries({ db, controller: successor, runIds: [runId], restartKind: "hard" });
    // Shorten the first term through the real lease writer, not by moving the database clock.
    await renewNativeSessionExecutionLease({ ...lease, leaseTtlMs: 2_000 });
    const [initial] = await db.execute<{ until: string }>(sql`select lease_expires_at::text as until
      from native_run_finalizations where run_id = ${runId}`);
    const lost: string[] = [];
    const guards = [lease, other.lease].map(binding => startNativeSessionExecutionLeaseRenewal({ ...binding,
      remote: true, onLost: async () => { lost.push(binding.runId); } }));
    let retiring: Promise<boolean> | undefined;
    try {
      await db.transaction(async tx => {
        const receipts = await appendHeartbeatRunEventBatch(tx as unknown as Db, [event(1), event(3)]);
        expect(receipts.map(row => row.highestContiguousSourceSeq)).toEqual([1, 1]);
        const [writer] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        retiring = retireNativeRunnerIncarnation(db, { ...owner, companyId, issueId, leaseOwner: lease.leaseOwner }, native.runnerInstanceId, null);
        await waitForCondition("the stop decision to wait for intake", async () => {
          const [wait] = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
            and ${writer!.pid}::int = any(pg_blocking_pids(pid))`);
          return !!wait;
        });
        await renewNativeExecutionLeasesNow(db);
        await waitForCondition("the original lease deadline", async () => {
          const [clock] = await tx.execute(sql`select clock_timestamp() > ${initial!.until}::timestamptz as past`);
          return clock?.past === true;
        });
        // A single fallback would write a different transaction id, even if it succeeded.
        const [batch] = await db.execute(sql`select count(distinct xmin::text)::int as writers,
          count(*) filter (where lease_expires_at > clock_timestamp() and runner_retirement is null)::int as live
          from native_run_finalizations where run_id in (${runId}, ${other.run.runId})`);
        expect(batch).toEqual({ writers: 1, live: 2 });
        expect(await peer()).toMatchObject([{ kind: "awaiting_evidence", reason: "recovery_rows_busy" }]);
      });
      expect(await retiring).toBe(true);
      expect(await peer()).toMatchObject([{ kind: "awaiting_evidence", reason: "remote_controller_lease_live" }]);
      expect(lost).toEqual([]);
    } finally {
      await Promise.all([retiring, ...guards.map(guard => guard.stop())]);
    }
  });

  it("renews alone while a streaming append holds the owner and waits for the run", async () => {
    const { run: { db, runId }, lease, event } = await claimRun("STREAM");
    let pending: ReturnType<typeof appendHeartbeatRunEventBatch> | undefined;
    try {
      await db.transaction(async tx => {
        const [writer] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid from heartbeat_runs where id = ${runId} for no key update`);
        pending = appendHeartbeatRunEventBatch(db, [event(1), event(2)]);
        await waitForCondition("the streaming allocation to wait for the run", async () => {
          const [wait] = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
            and ${writer!.pid}::int = any(pg_blocking_pids(pid))`);
          return !!wait;
        });
        expect(await tx.execute(sql`select 1 from native_run_finalizations where run_id = ${runId} for update skip locked`)).toHaveLength(0);
        await renewNativeSessionExecutionLease({ ...lease, leaseTtlMs: 60_000 }, { statementTimeoutMs: 1_000 });
      });
    } finally { await pending; }
    expect((await pending)!.map(row => row.highestContiguousSourceSeq)).toEqual([1, 2]);
  });

  it("says once per try why a renewal was missed, and how long the lease still runs", async () => {
    const { run: { db, runId }, lease } = await claimRun("MISSED");
    // The records about this run as the server's own logger writes them: only where they go is changed.
    const said: Array<Record<string, unknown>> = [];
    const output = logger as unknown as Record<symbol, unknown>;
    const streamSym = pino.symbols.streamSym as unknown as symbol;
    const destination = output[streamSym];
    output[streamSym] = { write: (text: string) => {
      const { time: _time, pid: _pid, hostname: _hostname, ...record } = JSON.parse(text) as Record<string, unknown>;
      if (record.runId === runId) said.push(record);
    } };
    const missed = { level: pino.levels.values.warn, msg: "native execution lease renewal missed", runId,
      waitedMs: expect.any(Number), leaseLeftMs: expect.any(Number) };
    // The share lock that a run's own server call holds on its lease, until `during` is done.
    const behindCall = (during: (renewal: Promise<void>, pid: number) => Promise<unknown>) => db.transaction(async tx => {
      const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid from native_run_finalizations
        where run_id = ${runId} for share`);
      const renewal = renewNativeExecutionLeasesNow(db);
      await during(renewal, holder!.pid);
      return { renewal };
    });
    const lost: string[] = [];
    const start = () => startNativeSessionExecutionLeaseRenewal({ ...lease, remote: true, onLost: async () => { lost.push(runId); } });
    let guard = start();
    try {
      // Renewed in the shared batch: nothing to say.
      await renewNativeExecutionLeasesNow(db);
      expect(said).toEqual([]);

      // Skipped by the batch, and cancelled while it waited alone. The next try says so again.
      for (const attempt of [1, 2]) {
        await behindCall(renewal => renewal);
        expect(said).toEqual([{ ...missed, try: attempt, why: "cancelled", skipped: true }]);
        const [line] = said.splice(0);
        expect(line!.waitedMs).toBeGreaterThanOrEqual(9_900);
        expect(line!.leaseLeftMs).toBeGreaterThan(30_000);
        expect(line!.leaseLeftMs).toBeLessThan(60_000 - attempt * 9_900);
      }

      // Skipped, then renewed alone once the call was over.
      const { renewal } = await behindCall((_renewal, pid) => waitForCondition("the renewal to wait for the call", async () =>
        Boolean((await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and ${pid}::int = any(pg_blocking_pids(pid))`))[0])));
      await renewal;
      expect(said).toEqual([{ ...missed, level: pino.levels.values.info, msg: "native execution lease renewed late: its row was busy",
        try: 3, why: "busy", skipped: true }]);
      // What is left is the renewed lease's rest, not that of the lease which was running out.
      const [late] = said.splice(0);
      expect(guard.remainingMs()).toBeGreaterThan(55_000);
      expect(late!.leaseLeftMs).toBeGreaterThanOrEqual(Math.floor(guard.remainingMs()));
      expect(late!.leaseLeftMs).toBeLessThanOrEqual(60_000);

      // The late success began a new count, and the next renewal is without trouble again: nothing to say.
      await renewNativeExecutionLeasesNow(db);
      expect(said).toEqual([]);
      expect(lost).toEqual([]);

      // This controller was fenced: the lease is lost, and the line says why.
      const boot = eq(controllerInstances.bootId, lease.controller.bootId);
      await db.update(controllerInstances).set({ fencedAt: new Date() }).where(boot);
      await renewNativeExecutionLeasesNow(db);
      expect(said.splice(0)).toEqual([{ ...missed, try: 1, why: "fenced", skipped: false }]);
      await expect(guard.stop()).rejects.toThrow("native_session_lease_lost");
      expect(lost).toEqual([runId]);
      await db.update(controllerInstances).set({ fencedAt: null }).where(boot);

      // The row has another owner.
      guard = start();
      await db.update(nativeRunFinalizations).set({ leaseOwner: "another-owner" }).where(eq(nativeRunFinalizations.runId, runId));
      await renewNativeExecutionLeasesNow(db);
      expect(said.splice(0)).toEqual([{ ...missed, try: 1, why: "not_found", skipped: true }]);
      await expect(guard.stop()).rejects.toThrow("native_session_lease_lost");

      // The database refuses in words and with a code of its own: neither is one of the reasons a line may name.
      await db.update(nativeRunFinalizations).set({ leaseOwner: lease.leaseOwner }).where(eq(nativeRunFinalizations.runId, runId));
      await db.execute(sql`create function refuse_renewal() returns trigger language plpgsql as $$
        begin raise exception 'private words' using errcode = 'ZZPRV'; end $$`);
      await db.execute(sql`create trigger refuse_renewal before update on native_run_finalizations
        for each row execute function refuse_renewal()`);
      guard = start();
      try { await renewNativeExecutionLeasesNow(db); } finally { await db.execute(sql`drop function refuse_renewal() cascade`); }
      expect(said.splice(0)).toEqual([{ ...missed, try: 1, why: "other", skipped: false }]);
      await expect(guard.stop()).rejects.toThrow();
    } finally {
      output[streamSym] = destination;
      await guard.stop().catch(() => undefined);
    }
  }, 60_000);

  it("won't change the generation while only the coordinator identity is pinned", async () => {
    const { db, runId, preparedProfile } = await fixture.seedRun("PINNED");
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace() } })
      .where(eq(heartbeatRuns.id, runId));
    const claim = () => claimNativeRestartRecoveries({ db, controller: fixture.current.successor, runIds: [runId], restartKind: "hard" });
    await db.transaction(async tx => {
      // Leave the issue and run unlocked: neither may mask a missing owner lock in the claimant.
      await tx.execute(sql`select 1 from native_run_finalizations where run_id = ${runId} for key share`);
      expect(await claim()).toMatchObject([{ kind: "awaiting_evidence", reason: "recovery_rows_busy" }]);
    });
    expect(await claim()).toMatchObject([{ kind: "bootstrap_incomplete", controllerGeneration: 1 }]);
    // The other identity writers must observe the same lock protocol as this claim.
    assertNativeEventOwnerLocks();
  });

  it("rejects a previous generation before allocating either a single event or a batch", async () => {
    const { run: { db, runId }, event, owner } = await claimRun("PREVIOUS");
    const before = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    for (const previous of [{ ...owner, generation: 0 }, { ...owner, bootId: null, generation: 0 }, { ...owner, bootId: randomUUID() }]) {
      const stale = (seq: number) => ({ ...event(seq), owner: previous });
      await expect(appendHeartbeatRunEvent(db, stale(1))).rejects.toBeInstanceOf(RunEventOwnerLostError);
      await expect(appendHeartbeatRunEventBatch(db, [stale(1), stale(2)])).rejects.toBeInstanceOf(RunEventOwnerLostError);
    }
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual(before);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).toEqual([]);
  });
});
