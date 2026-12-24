// Fork suite. A native run on a reused sandbox fails before any provider work because the previous run's Runner
// there could not be retired, and its files must be saved by the system. When the failure path's own save is not
// recorded (its lock is taken), the run's fresh continuation can come before the durable preservation work. That
// continuation must never hand the task's workspace on at its last save while the failed writer still holds files
// that no save recorded: it waits for the save, and for its capture, and writes nothing itself. Nothing is dropped.
// Real PostgreSQL. The entries are the ones the failure path, the run's release, the fresh continuation (every
// carrier decides through it) and the durable preservation work call, in the order a test server showed.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { CONTINUED_FROM_LAST_SAVE_NOTICE, readRemoteWorkspaceAuthority, remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { admitExplicitNativeContinuation } from "../explicit-native-continuation.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { preparePredecessorRetirementFallback, releaseUnchangedFallbackWorkspace } from "../heartbeat/predecessor-retirement-fallback.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { getStorageService } from "../../storage/index.js";
import { proveRemoteWorkspaceUnchanged, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-proof.js";
import { sayWhatFilesTheTurnHas } from "../last-save-notice.fork.js";
import { failSystemRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../system-recovery-state.js";
import { requestTaskRetry } from "../task-retry.js";
import { rearmExhaustedStopProof } from "../workspace-recovery-stop-proof.js";
import * as failedWorkspaceRecovery from "./native-failed-workspace-recovery.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";

const { preserveNativeFailedWorkspace, registerCancelledWorkspacePreservationWork } = failedWorkspaceRecovery;
const RETIREMENT_FAILURE = "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).";
const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;
/** failRun's terminal record (run-completion.ts) for a run promoted to native at selection. */
const FAILURE_RECORD = { stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
  executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, continuationScheduling: "refused" };
const EPOCH = 45;

describe("a fresh continuation never hands on a failed native writer's workspace before its save (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let holderDb: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("failed-writer-continuation-save-");
    db = createDb(database.connectionString);
    holderDb = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { await db.transaction(async tx => {
    await tx.execute(sql`set local client_min_messages = warning`);
    await tx.execute(sql`truncate companies cascade`);
  }); });
  afterAll(async () => { await holderDb?.$client.end({ timeout: 5 }); await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  /**
   * A native run that resumed a reused warm sandbox, as the executor leaves it when it throws before any provider
   * work: its coordinator claim keeps its owner, its prepared epoch is the workspace's dirty one (the files the
   * previous turn left past its last save are on the sandbox), and its setup refreshed the workspace configuration.
   */
  async function resumedWriter(endedAgoMs: number) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), predecessorRunId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseId}`;
    const finishedAt = new Date(Date.now() - endedAgoMs);
    const startedAt = new Date(finishedAt.getTime() - 9_000);
    await db.insert(companies).values({ id: companyId, name: "Reviews", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle" });
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the forty lines", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: AUTHORITY_SCHEMA, epoch: EPOCH, dirty: true, source: { kind: "empty" },
        location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd }, snapshotId, writerRunId: runId },
        [UNCHANGED_BASELINE_KEY]: { schema: UNCHANGED_BASELINE_SCHEMA, epoch: EPOCH, runId, snapshotId } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId },
      createdAt: startedAt, startedAt,
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: RUN_REFERENCE_SCHEMA, workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: EPOCH, state: "prepared", snapshotId } } }).returning();
    // The executor's claim: renewal stopped when it threw, so its lease lapses 60 s after the failure.
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1,
      leaseOwner: `runner-instance:${randomUUID()}`, leaseExpiresAt: new Date(finishedAt.getTime() + 60_000) });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "error", stream: "system",
      level: "error", message: RETIREMENT_FAILURE });
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      executionWorkspaceId: workspaceId, environmentId: environment!.id, provider: "sandbox-test", providerLeaseId,
      status: "active", leasePolicy: "reuse_by_environment", metadata: { remoteCwd, agentId } }).returning();
    await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId, issueId,
      phase: "workspace_config_freshness", status: "succeeded", startedAt, finishedAt: startedAt });
    return { companyId, agentId, issueId, runId, workspaceId, leaseId, providerLeaseId, predecessorRunId, snapshotId, finishedAt,
      run: run!, lease: lease! };
  }
  type Writer = Awaited<ReturnType<typeof resumedWriter>>;

  /** The task's last save, as an earlier turn left it: its record and its object in the store. */
  async function storeLastSave(f: Writer) {
    const objectKey = `${f.companyId}/workspace-snapshots/${f.workspaceId}/${f.snapshotId}/archive`;
    const [operation] = await db.insert(workspaceOperations).values({ companyId: f.companyId, executionWorkspaceId: f.workspaceId, issueId: f.issueId,
      phase: "remote_workspace_snapshot", status: "succeeded", finishedAt: new Date() }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: f.snapshotId, companyId: f.companyId, executionWorkspaceId: f.workspaceId,
      sourceRunId: f.predecessorRunId, sourceOperationId: operation!.id, generation: 1, epoch: EPOCH - 1, status: "committed", objectKey,
      sha256: "c".repeat(64), byteSize: 100, key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    await getStorageService().putFile({ companyId: f.companyId, namespace: "workspace-snapshots", originalFilename: null, objectKey,
      contentType: "application/octet-stream", body: Buffer.alloc(100) });
  }

  /** A read-only session holds the run's coordinator row FOR KEY SHARE (it writes nothing), as on the test server. */
  async function withCoordinatorRowHeld<T>(f: Writer, during: () => Promise<T>): Promise<T> {
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const isHeld = new Promise<void>(resolve => { held = resolve; });
    const holder = holderDb.transaction(async tx => {
      await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${f.runId} for key share`);
      held();
      await released;
    });
    await isHeld;
    try { return await during(); } finally { release(); await holder; }
  }

  /**
   * The failure path, as this build runs it: the heartbeat's fallback, failRun's terminal record, the refused
   * release (the setup's configuration refresh is not file-neutral), the coordinator's end where the build does
   * it (run-completion.ts; its error is only logged, so `missed` leaves the coordinator as the executor left it), then
   * the inline save (heartbeat.ts), which does not get its lock and records nothing.
   */
  async function failWithoutInlineSave(f: Writer, options: { coordinatorEnd?: "missed" } = {}) {
    const error = new NativePredecessorRetirementUnprovenError(f.predecessorRunId, f.providerLeaseId,
      new Error("runner_port_holder_owner_not_settled"));
    expect(await preparePredecessorRetirementFallback(db, f.run, error))
      .toMatchObject({ providerWorkStarted: false, replacedProviderLeaseIds: [f.providerLeaseId] });
    const [failed] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: f.finishedAt, errorCode: "adapter_failed",
      error: RETIREMENT_FAILURE, resultJson: FAILURE_RECORD }).where(eq(heartbeatRuns.id, f.runId)).returning();
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(await proveRemoteWorkspaceUnchanged(db, { workspace: workspace!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)!,
      callerOwnsWriter: true, isSavedRepository: () => true })).toEqual({ proven: false, reason: "workspace_operation_recorded" });
    expect(await releaseUnchangedFallbackWorkspace(db, failed!)).toBe(false);
    const endCoordinator = (failedWorkspaceRecovery as Record<string, unknown>).endUnstartedNativeCoordinator as
      ((db: unknown, run: unknown) => Promise<boolean>) | undefined;
    await withCoordinatorRowHeld(f, async () => {
      if (endCoordinator && options.coordinatorEnd !== "missed") expect(await endCoordinator(db, failed!)).toBe(true);
      await expect(preserveNativeFailedWorkspace(db, failed!, { allowPreterminal: true })).rejects.toThrow();
    });
    expect(await holdsOf(f, "native-workspace")).toEqual([]);
    return failed!;
  }

  /** The run's release: the wake queue's task lock and incident decision (the run's continuation hold). */
  async function release(f: Writer) {
    await createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => null, getRoutineEnv: async () => ({}),
      resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId: f.companyId, runId: f.runId, now: new Date() },
        async () => ({ outcome: { kind: "released" }, postCommitEffects: [] }));
  }

  /** One pass of the durable preservation work, as the server registers it. */
  async function preservationPass() {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    const work = registerCancelledWorkspacePreservationWork(db, coordinator, () => true, async () => true);
    try { await work.ready; } finally { await work.stop(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }

  const readRun = async (f: Writer) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  const holdsOf = async (f: Writer, kind?: "native-workspace") => (await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId))))
    .filter(hold => !kind || hold.fingerprint === `${kind}:${f.runId}`);
  const authorityOf = async (f: Writer) => {
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    return { authority: readRemoteWorkspaceAuthority(workspace!.metadata)!, abandoned: workspace!.metadata?.remoteWorkspaceAbandonedEpochs };
  };
  /** The files are with the failed writer, or with a recorded system save of them: never handed on without them. */
  async function expectFilesKeptOrSaved(f: Writer) {
    const { authority, abandoned } = await authorityOf(f);
    const save = (await holdsOf(f, "native-workspace"))[0];
    const recovery = save ? readSystemRecovery(save.evidence) : null;
    if (authority.writerRunId === f.runId) {
      expect(authority).toMatchObject({ epoch: EPOCH, dirty: true, writerRunId: f.runId });
      expect(abandoned ?? []).toEqual([]);
      return { kept: true as const, recovery };
    }
    // The workspace moved on: only once the system's save of these files completed.
    expect({ handedOnAt: authority, save: recovery?.state ?? "no save recorded" }).toMatchObject({ save: "complete" });
    return { kept: false as const, recovery };
  }

  it("a continuation that comes before the save waits for it, writes nothing to the run, and hands nothing on", async () => {
    const f = await resumedWriter(20_000);
    await failWithoutInlineSave(f);
    await release(f);
    const before = await readRun(f);

    // 8 to 30 s after the failure, before the durable work's next attempt: the continuation decides.
    const decided = await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId, trigger: "recovery_refused" });

    expect(decided).toMatchObject({ kind: "exact_recovery_pending", reason: "failed_writer_save_pending" });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);
    // The continuation records nothing itself: the run's stored result is as the failure path wrote it, and no save hold exists.
    expect(JSON.stringify((await readRun(f)).resultJson)).toBe(JSON.stringify(before.resultJson));
    expect(await holdsOf(f, "native-workspace")).toEqual([]);

    // The durable preservation work records the save; the continuation then waits for its capture.
    await preservationPass();
    expect(await holdsOf(f, "native-workspace")).toEqual([expect.objectContaining({ ownerType: "system" })]);
    for (const minutes of [1, 5]) {
      const later = await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId, trigger: "recovery_refused",
        now: new Date(f.finishedAt.getTime() + minutes * 60_000) });
      expect(later).toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
      const kept = await expectFilesKeptOrSaved(f);
      expect(kept).toMatchObject({ kept: true, recovery: { sourceRunId: f.runId, state: "scheduled" } });
    }
  });

  it("a person's Retry that records the save waits for its capture instead of continuing in a fresh, empty workspace", async () => {
    const f = await resumedWriter(20_000);
    await failWithoutInlineSave(f);
    await release(f);
    const actorId = randomUUID();

    const retry = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId,
      idempotencyKey: randomUUID(), observedRunId: f.runId });
    expect(retry).toMatchObject({ accepted: true });
    // The Retry recorded the save; its capture is scheduled.
    const [save] = await holdsOf(f, "native-workspace");
    expect(readSystemRecovery(save!.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    // The sandbox is stopped, and the run's lease released with the provider's stop receipt bound to it.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { ...f.lease.metadata, remoteExecutionTermination: remoteTerminationReceipt(f.lease,
        { providerLeaseId: f.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, f.leaseId));
    // The Retry's own admission, as dispatch asks it for the Retry's run.
    const admit = async () => {
      const blocked: string[] = [];
      const admitted = await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        actorType: "user", actorId, reason: "task_retry", commentId: null, successorRunId: randomUUID(),
        taskRetryRequestId: retry.requestId!, dryRun: true, onBlocked: reason => { blocked.push(reason); } });
      return { admitted: Boolean(admitted), mode: admitted?.readiness?.mode ?? null, blocked };
    };

    expect(await admit()).toEqual({ admitted: false, mode: null, blocked: ["workspace_repair_required"] });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);

    // Once nothing saves them any more, the Retry goes on in the task's own folder from its last save, not in another, empty one.
    // Asking for that changes nothing yet: the files are still the failed run's.
    await db.update(issueRecoveryActions).set({ evidence: { ...save!.evidence, systemRecovery: failSystemRecovery(
      readSystemRecovery(save!.evidence)!, new SystemRecoveryFailure("historical_source_missing", "use_alternative_strategy")) } })
      .where(eq(issueRecoveryActions.id, save!.id));
    // Its last save must be in the store for that. Without it the folder cannot be had again: a new one then.
    expect(await admit()).toEqual({ admitted: true, mode: "fresh_isolated_workspace", blocked: [] });
    await storeLastSave(f);
    expect(await admit()).toEqual({ admitted: true, mode: null, blocked: [] });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);
  });

  it("when the failure path could not end the coordinator either, no continuation hands the files on, before or after its bound", async () => {
    // Two minutes after the failure: the executor's spent claim has lapsed, and no save is recorded.
    const f = await resumedWriter(2 * 60_000);
    await failWithoutInlineSave(f, { coordinatorEnd: "missed" });
    await release(f);
    const before = await readRun(f);
    const decide = (minutes: number) => ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId,
      trigger: "recovery_refused", now: new Date(f.finishedAt.getTime() + minutes * 60_000) });

    expect(await decide(2)).toMatchObject({ kind: "exact_recovery_pending", reason: "failed_writer_save_pending" });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);
    // Past the fallback's bound, a save still not recorded goes to a person, with the files held.
    expect(await decide(11)).toEqual({ kind: "person_owned", reason: "failed_writer_save_pending" });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);
    expect(JSON.stringify((await readRun(f)).resultJson)).toBe(JSON.stringify(before.resultJson));

    // The durable preservation work ends the spent claim and records the save; the capture is then waited for.
    await preservationPass();
    expect(await holdsOf(f, "native-workspace")).toEqual([expect.objectContaining({ ownerType: "system" })]);
    expect(await decide(31)).toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
    expect((await expectFilesKeptOrSaved(f)).kept).toBe(true);
  });

  it.each([["had begun a turn", [CONTINUED_FROM_LAST_SAVE_NOTICE]], ["had sent a turn that was cut before its first word", [CONTINUED_FROM_LAST_SAVE_NOTICE]], ["had not", []]] as const)(
    "when the stop stays unproven, the continuation waits for one round of the capture, not for the next: a run that %s", async (turn, notices) => {
    const f = await resumedWriter(20_000);
    await failWithoutInlineSave(f);
    await release(f);
    await preservationPass();
    if (turn === "had begun a turn") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 2,
      eventType: "turn.accepted", payload: { prpEvent: { turnId: "turn-1" } } });
    if (turn.startsWith("had sent")) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 2, eventType: "turn.submitted" });
    const at = (minutes: number) => f.finishedAt.getTime() + minutes * 60_000;
    const decide = (minutes: number) => ensureFreshContinuation(db, { companyId: f.companyId, runId: f.runId, trigger: "recovery_refused", now: new Date(at(minutes)) });
    const save = async () => (await holdsOf(f, "native-workspace"))[0]!;
    const waiting = { kind: "exact_recovery_pending", reason: "saved_work_recovery_running" };
    expect(await decide(1)).toMatchObject(waiting);
    // Every try of the first round finds the stop unproven, each when its wait is over.
    let state = readSystemRecovery((await save()).evidence)!, now = at(1);
    for (; state.state !== "exhausted"; now = state.nextAttemptAt ?? now)
      state = failSystemRecovery(reserveSystemRecoveryAttempt(state, now)!, new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence"), { now });
    expect(state.attempts).toBe(6);
    await db.update(issueRecoveryActions).set({ evidence: { ...(await save()).evidence, systemRecovery: state } }).where(eq(issueRecoveryActions.id, (await save()).id));
    // The worker begins again before the task looks. That round would need as long again.
    expect(await rearmExhaustedStopProof(db, { ...f, actionId: (await save()).id }, state, now + 1_000)).toBe(true);
    expect((await save()).evidence).toMatchObject({ systemRecovery: { state: "scheduled" }, stopProofRecovery: { rearms: 1 } });

    expect(await decide((now - f.finishedAt.getTime()) / 60_000 + 1)).toMatchObject({ kind: "continued", isolation: "remote_epoch" });
    const { authority, abandoned } = await authorityOf(f);
    expect(authority, "from the last save").toMatchObject({ epoch: EPOCH + 1, snapshotId: f.snapshotId, writerRunId: null });
    expect(abandoned, "the old sandbox is known, with its files").toEqual([expect.objectContaining({ runId: f.runId })]);
    expect(await save(), "no later round is left to save them").toMatchObject({ status: "resolved" });
    const said = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).map(comment => comment.body);
    expect(await said(), "not before the next start has the folder").toEqual([]);
    for (let n = 0; n < 2; n++) await sayWhatFilesTheTurnHas(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, workspaceId: f.workspaceId });
    expect(await said(), "once").toEqual(notices);
  });
});
