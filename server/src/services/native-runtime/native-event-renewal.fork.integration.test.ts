import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { assertNativeEventOwnerLocks } from "../../__tests__/helpers/native-event-owner-lock.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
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
