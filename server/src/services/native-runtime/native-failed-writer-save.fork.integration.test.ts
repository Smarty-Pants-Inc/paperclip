// Fork suite. A native run on a reused sandbox fails before any provider work because the previous run's
// Runner there could not be retired. Its setup recorded a workspace operation, so its workspace cannot be
// proven unchanged and its files must be saved by the system. When that save is not recorded on the failure
// path, the ended writer must not hold the task's workspace with no save until setup refuses every later run:
// the system still records the save, drops no file and releases nothing.
// Real PostgreSQL. The entries are the ones the failure path, Retry and a person's message, the orphan lease
// sweep, workspace reservation and the durable preservation work call.
import { randomUUID } from "node:crypto";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults,
  workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { preparePredecessorRetirementFallback, releaseUnchangedFallbackWorkspace } from "../heartbeat/predecessor-retirement-fallback.js";
import { proveRemoteWorkspaceUnchanged, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-proof.js";
import { readRemoteWorkspaceWriterHold, remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { adoptHistoricalWorkspaceRecoveries } from "../workspace-recovery-backfill.js";
import { hasRequiredWorkspaceRecovery, LEGACY_WORKSPACE_RECOVERY_SCHEMA, WORKSPACE_RESTORE_RETENTION_KEY,
  workspaceRestoreResult } from "../workspace-restore-recovery-state.js";
import { endUnstartedNativeCoordinator, preserveNativeFailedWorkspace, preserveOrphanedNativeWorkspace,
  preserveTaskRemoteWorkspaceWriter, registerCancelledWorkspacePreservationWork } from "./native-failed-workspace-recovery.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-workspace-finalization-ownership.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { NATIVE_FINALIZATION_SUPERSEDED } from "./native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { hasConfirmedSandboxStopAndRetain, prepareSandboxStopAndRetain, settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { nativeRunProjectionWork } from "./native-run-projection-work.js";
import { activityRunProjectionRestColumns } from "../activity-run-projection.js";
import { heartbeatService } from "../heartbeat.js";

const RETIREMENT_FAILURE = "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).";
const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;
/** failRun's terminal record (run-completion.ts): every run gets its failure cause; only a run promoted to
 * native at selection also gets `executionRecovery`. Both shapes are on servers today. */
const PROMOTED_RECORD = { stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
  executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, continuationScheduling: "refused" };
const NATIVE_RECORD = { stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
  continuationScheduling: "refused" };
const TERMINAL_RECORDS = [["promoted to native at selection", PROMOTED_RECORD], ["native from the start", NATIVE_RECORD]] as const;

describe("an ended native writer whose save was not recorded still gets a system-owned save (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-failed-writer-save-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { await db.transaction(async tx => {
    await tx.execute(sql`set local client_min_messages = warning`);
    await tx.execute(sql`truncate companies cascade`);
  }); });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  /**
   * A native run that resumed a reused warm sandbox, as the executor leaves it when it throws before any
   * provider work: its coordinator claim keeps its owner (renewal stopped), its prepared epoch is the
   * workspace's dirty one, and its setup refreshed the workspace configuration.
   */
  async function resumedWriter(options: { endedAgoMs: number; claim: "spent" | "live"; lockHeldBy?: "none" | "other_run" }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), predecessorRunId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseId}`;
    const finishedAt = new Date(Date.now() - options.endedAgoMs);
    const startedAt = new Date(finishedAt.getTime() - 9_000);
    await db.insert(companies).values({ id: companyId, name: "Reviews", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle" });
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: AUTHORITY_SCHEMA, epoch: 45, dirty: true, source: { kind: "empty" },
        location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd }, snapshotId, writerRunId: runId },
        [UNCHANGED_BASELINE_KEY]: { schema: UNCHANGED_BASELINE_SCHEMA, epoch: 45, runId, snapshotId } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId },
      createdAt: startedAt, startedAt,
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: RUN_REFERENCE_SCHEMA, workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 45, state: "prepared", snapshotId } } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1,
      leaseOwner: `runner-instance:${randomUUID()}`,
      leaseExpiresAt: options.claim === "spent" ? new Date(finishedAt.getTime() + 60_000) : new Date(Date.now() + 60_000) });
    // The run's own error event, as the failure path writes it.
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "error", stream: "system",
      level: "error", message: RETIREMENT_FAILURE });
    if (options.lockHeldBy === "other_run") {
      // The task's lock moved to the queued run that waits behind this writer.
      const [waiting] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "queued", runtimeMode: "native",
        invocationSource: "assignment", contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: waiting!.id }).where(eq(issues.id, issueId));
    }
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      executionWorkspaceId: workspaceId, environmentId: environment!.id, provider: "sandbox-test", providerLeaseId,
      status: "active", leasePolicy: "reuse_by_environment", metadata: { remoteCwd, agentId } }).returning();
    await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId, issueId,
      phase: "workspace_config_freshness", status: "succeeded", startedAt, finishedAt: startedAt });
    return { companyId, issueId, runId, workspaceId, leaseId, providerLeaseId, predecessorRunId, finishedAt, run: run!, lease: lease! };
  }
  type Writer = Awaited<ReturnType<typeof resumedWriter>>;

  /** The failure path up to its save: the heartbeat's fallback, failRun's terminal write, and the refused release. */
  async function failBeforeProviderWork(f: Writer, resultJson: Record<string, unknown> = PROMOTED_RECORD) {
    const error = new NativePredecessorRetirementUnprovenError(f.predecessorRunId, f.providerLeaseId,
      new Error("runner_port_holder_owner_not_settled"));
    expect(await preparePredecessorRetirementFallback(db, f.run, error))
      .toMatchObject({ providerWorkStarted: false, replacedProviderLeaseIds: [f.providerLeaseId] });
    const [failed] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: f.finishedAt, errorCode: "adapter_failed",
      error: RETIREMENT_FAILURE, resultJson }).where(eq(heartbeatRuns.id, f.runId)).returning();
    // The workspace cannot be handed on unchanged: the setup's configuration refresh is not file-neutral.
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(await proveRemoteWorkspaceUnchanged(db, { workspace: workspace!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)!,
      callerOwnsWriter: true, isSavedRepository: () => true })).toEqual({ proven: false, reason: "workspace_operation_recorded" });
    expect(await releaseUnchangedFallbackWorkspace(db, failed!)).toBe(false);
    return failed!;
  }

  const readRun = async (f: Writer) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  const coordinatorOf = async (f: Writer) => (await db.select().from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, f.runId)))[0]!;
  const holdsOf = (f: Writer) => db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
  const authorityOf = async (f: Writer) => readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces)
    .where(eq(executionWorkspaces.id, f.workspaceId)))[0]!.metadata)!;
  /** What workspace reservation reads for the task's next run. */
  const holdForNextRun = async (f: Writer) =>
    readRemoteWorkspaceWriterHold(db, { companyId: f.companyId, authority: await authorityOf(f), runId: randomUUID() });
  /** One pass of the durable preservation work, as the server registers it. */
  async function preservationPass() {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    const work = registerCancelledWorkspacePreservationWork(db, coordinator, () => true, async () => true);
    try { await work.ready; } finally { await work.stop(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }
  /** `inline`: the failure path's own save writes the facts into the result it stores. `late`: a save recorded
   * after the result was stored keeps them beside it (the runner profile) and in the hold. */
  async function expectSystemSave(f: Writer, recordedBy: "inline" | "late") {
    const facts = { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.leaseId] } };
    const saved = await readRun(f);
    // Every reader reads the run's facts through this one view.
    expect(workspaceRestoreResult(saved)).toMatchObject(facts);
    if (recordedBy === "inline") expect(saved.resultJson).toMatchObject(facts);
    else {
      expect(hasRequiredWorkspaceRecovery(saved.resultJson)).toBe(false);
      expect(saved.runnerProfileJson?.[WORKSPACE_RESTORE_RETENTION_KEY]).toEqual(facts);
    }
    const holds = await holdsOf(f);
    expect(holds).toHaveLength(1);
    expect(holds[0]!.evidence).toMatchObject(facts);
    // A controller that only reads the stored result needs this source before historical adoption runs.
    expect(holds[0]!.evidence.historicalWorkspaceSource).toEqual(recordedBy === "late"
      ? { schema: "paperclip.historical-workspace-source.v1", runId: f.runId, leaseIds: facts.workspaceRestoreRecovery.leaseIds }
      : undefined);
    expect(holds[0]).toMatchObject({ ownerType: "system", fingerprint: `native-workspace:${f.runId}` });
    expect(readSystemRecovery(holds[0]!.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    expect(await coordinatorOf(f)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, resultId: null });
    const recorded = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.workspace_recovery_required")));
    expect(recorded.map(row => row.runId)).toEqual([f.runId]);
  }
  /** The files are kept: the writer still holds its dirty epoch, nothing was handed on. */
  async function expectFilesKept(f: Writer) {
    expect(await authorityOf(f)).toMatchObject({ epoch: 45, dirty: true, writerRunId: f.runId });
  }
  /** The stored result as Postgres keeps it, byte for byte. */
  const storedResultText = async (f: Writer) => (await db.select({ text: sql<string | null>`${heartbeatRuns.resultJson}::text` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.text;
  /** A save recorded after the result was stored: what happened, its error, its stored result and its events are
   * as written; only the runner profile gains the save's facts. */
  async function expectRecordKept(f: Writer, before: typeof heartbeatRuns.$inferSelect, beforeText: string | null) {
    const after = await readRun(f);
    expect(after).toMatchObject({ status: before.status, errorCode: before.errorCode, error: before.error,
      startedAt: before.startedAt, finishedAt: before.finishedAt });
    expect(await storedResultText(f)).toBe(beforeText);
    expect(after.resultJson).toEqual(before.resultJson);
    const { [WORKSPACE_RESTORE_RETENTION_KEY]: _facts, ...profile } = after.runnerProfileJson!;
    expect(profile).toEqual(before.runnerProfileJson);
    expect((await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId))).map(event => event.message))
      .toEqual([RETIREMENT_FAILURE]);
  }

  // Compare the text PostgreSQL stores for each value, including whole nested objects. Read the
  // retention keys separately because adoption extends that one profile entry on a late save.
  async function storedRow(f: Writer) {
    const keyText = (record: SQL) => sql<Record<string, string>>`(select coalesce(jsonb_object_agg(k, (${record} -> k)::text), '{}'::jsonb)
      from jsonb_object_keys(${record}) as keys(k))`;
    return (await db.select({
      resultText: sql<string>`result_json::text`,
      result: keyText(sql`result_json`),
      profile: keyText(sql`runner_profile_json`),
      retention: keyText(sql`runner_profile_json -> 'workspaceRestoreRetention'`),
      deliveryId: heartbeatRuns.executionStatusDeliveryId,
      updatedAt: sql<string>`updated_at::text`,
      otherColumns: sql<string>`(to_jsonb(heartbeat_runs) - array['result_json', 'runner_profile_json',
        'execution_status_delivery_id', 'updated_at'])::text`,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  }

  it.each(["late", "inline"] as const)("the %s save and historical adoption keep every earlier run field", async timing => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f, PROMOTED_RECORD);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    const before = await storedRow(f);
    expect(before.retention).toEqual({});
    const late = timing === "late";
    expect(await preserveNativeFailedWorkspace(db, failed, late ? { keepRunResult: true } : { allowPreterminal: true })).toBeTruthy();
    const saved = await storedRow(f);
    const [hold] = await holdsOf(f);
    await adoptHistoricalWorkspaceRecoveries(db);
    const adopted = await storedRow(f);

    const facts = { workspaceRestoreFailure: '"restore_failed"', workspaceRestoreRecovery: expect.any(String) };
    const profile = { ...before.profile, workspaceRestoreRetention: expect.any(String) };
    const note = { systemRecoveryAdoption: expect.any(String) };
    expect(saved.deliveryId).not.toBe(before.deliveryId);
    expect(saved.updatedAt).not.toBe(before.updatedAt);
    expect(saved).toEqual({ ...before, deliveryId: expect.any(String), updatedAt: expect.any(String),
      ...(late ? { profile, retention: facts } : { resultText: expect.any(String), result: { ...before.result, ...facts } }) });
    expect(adopted).toEqual({ ...saved,
      ...(late ? { profile, retention: { ...saved.retention, ...note } }
        : { resultText: expect.any(String), result: { ...saved.result, ...note } }) });
    const run = await readRun(f);
    expect(late ? run.runnerProfileJson?.[WORKSPACE_RESTORE_RETENTION_KEY] : run.resultJson).toMatchObject({
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.leaseId] },
      systemRecoveryAdoption: { policyVersion: 1, actionId: hold!.id },
    });
  });

  it.each(TERMINAL_RECORDS)("a writer the failure path left without a save gets it from the durable preservation work (run %s)", async (_shape, record) => {
    // An hour after the failure, past the workspace-busy cutoff.
    const f = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent" });
    const failed = await failBeforeProviderWork(f, record);
    // The failure path's own save (heartbeat.ts, allowPreterminal) meets the executor's spent claim.
    await expect(preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true }))
      .rejects.toBeInstanceOf(NativeWorkspaceFinalizationBusyError);
    // Retry, explicit continuation and a person's message, then the orphan lease sweep: none records it either.
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await preserveOrphanedNativeWorkspace(db, f.lease)).toBe(false);
    expect(await holdsOf(f)).toEqual([]);
    const before = await holdForNextRun(f);
    expect(before).toMatchObject({ kind: "held", writer: { runId: f.runId, ended: true } });
    // Reservation refuses the task's next run: setup_failed, "The workspace still has an unfinished writer or save operation."
    expect(remoteWorkspaceHoldRefusesStart(before)).toBe(true);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);

    await preservationPass();

    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
    // The writer now holds the workspace only while its save runs: the next run waits for the save instead of failing setup.
    const after = await holdForNextRun(f);
    expect(after).toMatchObject({ kind: "held", writer: { runId: f.runId, ended: true } });
    expect(remoteWorkspaceHoldRefusesStart(after)).toBe(false);
    // Another pass, or a later Retry, records nothing twice.
    await preservationPass();
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await holdsOf(f)).toHaveLength(1);
    await expectRecordKept(f, recordBefore, resultBefore);
  });

  // #2657's live-shape cell, read from this change: the same writer as restart recovery meets it.
  it.each(["other_run", "none"] as const)("restart recovery gives the same writer up and writes nothing; the durable preservation work saves it (the lock names %s)", async lockHeldBy => {
    const f = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent", lockHeldBy });
    const failed = await failBeforeProviderWork(f, NATIVE_RECORD);
    await expect(preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true }))
      .rejects.toBeInstanceOf(NativeWorkspaceFinalizationBusyError);
    // Restart recovery reads the failed run with its observed coordinator. The task's execution lock is no
    // longer this run's, so it returns at once and records nothing: no save, no terminal coordinator.
    expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] }))
      .toEqual([{ kind: "blocked", runId: f.runId, reason: "issue_execution_lock_changed" }]);
    expect(await holdsOf(f)).toEqual([]);
    expect(await coordinatorOf(f)).toMatchObject({ phase: "observed" });
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(true);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);

    await preservationPass();

    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
    // The ended coordinator is no longer a restart-recovery candidate.
    expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId] })).toEqual([]);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
  });

  it("the fallback's refusal ends the spent claim, so the failure path records the save at once", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    // settlePredecessorRetirementFallback (run-completion.ts) on a refused release: nothing ran under this coordinator.
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
    await expectSystemSave(f, "inline");
    await expectFilesKept(f);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
  });

  it("the orphan lease sweep records the save of a writer whose coordinator ended, and leaves its stored result as it is", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);

    expect(await preserveOrphanedNativeWorkspace(db, f.lease)).toBe(true);

    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
    // Retry after it records nothing more and still changes nothing.
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await holdsOf(f)).toHaveLength(1);
    await expectRecordKept(f, recordBefore, resultBefore);
  });

  it("a save the sweep could not write in time (a real PostgreSQL statement timeout) leaves nothing behind and is recorded on its retry", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);
    // The save's own write, the facts beside the result, is slower once than the save's statement timeout.
    await db.execute(sql`create sequence fork_late_save_slow_once`);
    await db.execute(sql.raw(`create function fork_late_save_slow_once() returns trigger language plpgsql as $$
      begin if new.id = '${f.runId}'::uuid
        and new.runner_profile_json->'${WORKSPACE_RESTORE_RETENTION_KEY}'->>'workspaceRestoreFailure' = 'restore_failed' then
        if nextval('fork_late_save_slow_once') = 1 then perform pg_sleep(16); end if; end if; return new; end $$`));
    await db.execute(sql`create trigger fork_late_save_slow_once before update on heartbeat_runs for each row execute function fork_late_save_slow_once()`);
    try {
      let retryAt: number | null = null;
      expect(await preserveOrphanedNativeWorkspace(db, f.lease, { onDeferredDeadline: at => { retryAt = at; } })).toBe(false);
      // The sweep comes back for it, and nothing of the timed-out save was kept.
      expect(retryAt).toBeGreaterThan(Date.now());
      expect(await holdsOf(f)).toEqual([]);
      expect(await readRun(f)).toEqual(recordBefore);
      await expectFilesKept(f);

      expect(await preserveOrphanedNativeWorkspace(db, f.lease)).toBe(true);
    } finally {
      await db.execute(sql`drop trigger if exists fork_late_save_slow_once on heartbeat_runs`);
      await db.execute(sql`drop function if exists fork_late_save_slow_once()`);
      await db.execute(sql`drop sequence if exists fork_late_save_slow_once`);
    }
    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
  }, 60_000);

  it("Retry and a person's message record the save of a writer whose coordinator ended, and leave its stored result as it is", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    // The fallback ended the coordinator, but the inline save did not land (its process ended first).
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await holdsOf(f)).toEqual([]);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);

    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);

    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
    // The durable work and the failure path's own save, arriving after it, record nothing more and still change nothing.
    const holds = await holdsOf(f);
    await preservationPass();
    expect(await preserveNativeFailedWorkspace(db, await readRun(f), { allowPreterminal: true })).toBeTruthy();
    expect(await holdsOf(f)).toEqual(holds);
    await expectRecordKept(f, recordBefore, resultBefore);
  });

  it("Retry records the save of a writer whose failure stored no result; run detail, execution evidence and the activity projection show it", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    // A failure that stored no result at all.
    await db.update(heartbeatRuns).set({ resultJson: null }).where(eq(heartbeatRuns.id, f.runId));
    const recordBefore = await readRun(f);

    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);

    await expectSystemSave(f, "late");
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, null);
    const facts = { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA } };
    const heartbeat = heartbeatService(db);
    expect((await heartbeat.getRun(f.runId))?.resultJson).toMatchObject(facts);
    expect((await heartbeat.getRun(f.runId, { includeExecutionEvidence: true }))?.resultJson).toMatchObject(facts);
    const [projected] = await db.select({ runId: heartbeatRuns.id, ...activityRunProjectionRestColumns(null) }).from(heartbeatRuns)
      .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
      .where(eq(heartbeatRuns.id, f.runId));
    expect(projected!._resultBundle?.resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
    expect(projected!._resultBundle?.execResult).toBeTruthy();
    expect(await storedResultText(f)).toBeNull();
  });

  it("the projection work records the save of an ended superseded export, and leaves its stored result as it is", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    // A newer run's result superseded this run's finalizer while it exported the workspace: the run ended
    // failed, its result was stored, and its files were never saved.
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "fixture", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: "a".repeat(64), createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: f.finishedAt, completionContractId: contractId,
      nativePhase: "terminal_failure", errorCode: NATIVE_FINALIZATION_SUPERSEDED, error: "A newer run decided this task.",
      resultJson: { finalizationPhase: "terminal_failure", finalizationReasonCode: NATIVE_FINALIZATION_SUPERSEDED } })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted",
      resultJson: { terminal: { runTerminalState: "succeeded" } }, canonicalSha256: "b".repeat(64) });
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", resultId, leaseOwner: null, leaseExpiresAt: null,
      failureCode: NATIVE_FINALIZATION_SUPERSEDED, failureDetail: { workspaceFinalizeAttempt: 1 } })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    // The run's release stopped and kept its sandbox (a plugin provider's stop), and the provider confirmed the stop.
    const [pluginLease] = await db.update(environmentLeases).set({ metadata: { ...f.lease.metadata, pluginId: randomUUID() } })
      .where(eq(environmentLeases.id, f.leaseId)).returning();
    const stopping = await prepareSandboxStopAndRetain(db, pluginLease!);
    expect(await settleStopOnlyCleanup(db, stopping!, { attemptId: String(stopping!.metadata?.pendingCleanupAttemptId),
      receipt: { providerLeaseId: f.providerLeaseId, state: "stopped" } })).toBeTruthy();
    expect(hasConfirmedSandboxStopAndRetain((await db.select().from(environmentLeases)
      .where(eq(environmentLeases.id, f.leaseId)))[0]!)).toBe(true);
    const recordBefore = await readRun(f);
    const resultBefore = await storedResultText(f);

    expect(await nativeRunProjectionWork(db).check({ id: f.runId, companyId: f.companyId, issueId: f.issueId, dueAt: 0 }))
      .toBeNull();

    const facts = { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.leaseId] } };
    const saved = await readRun(f);
    expect(workspaceRestoreResult(saved)).toMatchObject(facts);
    expect(saved.runnerProfileJson?.[WORKSPACE_RESTORE_RETENTION_KEY]).toEqual(facts);
    const holds = await holdsOf(f);
    expect(holds).toHaveLength(1);
    // An accepted result's files that were not put back: the hold is the board's, as on the failure path.
    expect(holds[0]).toMatchObject({ ownerType: "board", fingerprint: `native-workspace:${f.runId}`, evidence: facts });
    expect(holds[0]!.evidence.historicalWorkspaceSource).toEqual({
      schema: "paperclip.historical-workspace-source.v1", runId: f.runId, leaseIds: facts.workspaceRestoreRecovery.leaseIds,
    });
    await expectFilesKept(f);
    await expectRecordKept(f, recordBefore, resultBefore);
    // It is no longer the work's candidate; another check records nothing twice.
    expect(await nativeRunProjectionWork(db).check({ id: f.runId, companyId: f.companyId, issueId: f.issueId, dueAt: 0 }))
      .toBeNull();
    expect(await holdsOf(f)).toHaveLength(1);
    await expectRecordKept(f, recordBefore, resultBefore);
  });

  /** The run's release: the wake queue's task lock and incident decision. Its drain is not reached when it records the incident. */
  async function release(f: Writer) {
    let drained = false;
    await createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => null, getRoutineEnv: async () => ({}),
      resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId: f.companyId, runId: f.runId, now: new Date() },
        async () => { drained = true; return { outcome: { kind: "released" }, postCommitEffects: [] }; });
    return drained;
  }

  // Seen on a test server: with the coordinator ended at once, the failure path's save can land before the run's release.
  it("the failed run gets the same continuation whichever lands first, the release or the save", async () => {
    async function failAndSettle(order: "release_first" | "save_first" | "late_save") {
      const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
      const failed = await failBeforeProviderWork(f);
      expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
      if (order !== "save_first") expect(await release(f)).toBe(false);
      const resultBefore = await storedResultText(f);
      // late_save: the inline save never landed; a person's message (or Retry) records it after the release.
      if (order === "late_save") await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
      else expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
      if (order === "save_first") expect(await release(f)).toBe(false);
      if (order === "late_save") expect(await storedResultText(f)).toBe(resultBefore);

      const holds = await holdsOf(f);
      expect(holds.map(hold => hold.fingerprint).sort()).toEqual([`native-continuation:${f.runId}`, `native-workspace:${f.runId}`]);
      // The continuation taken up once the save is done: the run continues from its saved work.
      const continuation = holds.find(hold => hold.fingerprint === `native-continuation:${f.runId}`)!;
      expect(continuation).toMatchObject({ status: "active", returnOwnerAgentId: f.run.agentId,
        cause: "native_continuation_requires_reconciliation", evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId } } });
      const save = holds.find(hold => hold.fingerprint === `native-workspace:${f.runId}`)!;
      expect(save).toMatchObject({ status: "resolved", ownerType: "system" });
      expect(save.evidence.nativeFailureBlock).toBeUndefined();
      expect(readSystemRecovery(save.evidence)).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked" });
      expect(await coordinatorOf(f)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, resultId: null });
      await expectFilesKept(f);
      return { continuation: { status: continuation.status, kind: continuation.kind, ownerType: continuation.ownerType,
        cause: continuation.cause }, save: { status: save.status, kind: save.kind, ownerType: save.ownerType, cause: save.cause } };
    }
    // Who owns the continuation (the board, or the system until its hand-off) is the terminal hold's own rule.
    // Whichever lands first, the run gets the same continuation and the same save hold.
    const releaseFirst = await failAndSettle("release_first");
    const saveFirst = await failAndSettle("save_first");
    expect(saveFirst).toEqual(releaseFirst);
    // A save recorded after the result was stored is continued the same way.
    expect(await failAndSettle("late_save")).toEqual(releaseFirst);
  });

  it("control: a save already continued is still the run's incident, so a later release writes no second continuation", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
    const [save] = await holdsOf(f);
    await db.update(issueRecoveryActions).set({ evidence: { ...save!.evidence, coalescedIntoRecoveryActionId: randomUUID(),
      continuationDelivery: "delivered" } }).where(eq(issueRecoveryActions.id, save!.id));

    expect(await release(f)).toBe(false);

    expect((await holdsOf(f)).map(hold => hold.fingerprint)).toEqual([`native-workspace:${f.runId}`]);
  });

  // NEVER OK: a run that may have done provider work, or whose owner may still be live, is never ended here.
  it.each([
    ["its claim's lease is still live", "live_claim"],
    ["its failure cause is not one raised before provider work", "other_cause"],
    ["its own record says provider work started", "provider_work_started"],
    ["it recorded a process", "process"],
    ["a runner event was recorded for it", "runner_event"],
  ] as const)("the durable work leaves the coordinator and writes no save when %s", async (_label, guard) => {
    const f = await resumedWriter({ endedAgoMs: guard === "live_claim" ? 1_000 : WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000,
      claim: guard === "live_claim" ? "live" : "spent" });
    await failBeforeProviderWork(f, guard === "other_cause" ? { stopReason: "adapter_failed", failureCause: "adapter_failed" }
      : guard === "provider_work_started" ? { ...NATIVE_RECORD, executionRecovery: { kind: "bootstrap", providerWorkStarted: true } }
        : NATIVE_RECORD);
    if (guard === "process") await db.update(heartbeatRuns).set({ processPid: 4242, processStartedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    if (guard === "runner_event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId,
      agentId: f.run.agentId, seq: 2, eventType: "turn.accepted", sourceEventId: `runner-${f.runId}` });
    const owner = (await coordinatorOf(f)).leaseOwner;

    await preservationPass();

    expect(await coordinatorOf(f)).toMatchObject({ phase: "observed", leaseOwner: owner });
    expect(await holdsOf(f)).toEqual([]);
    expect((await readRun(f)).resultJson?.workspaceRestoreFailure).toBeUndefined();
    await expectFilesKept(f);
  });
});
