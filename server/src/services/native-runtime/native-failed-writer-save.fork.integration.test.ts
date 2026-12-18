// Fork suite. A native run on a reused sandbox fails before any provider work because the previous run's
// Runner there could not be retired. Its setup recorded a workspace operation, so its workspace cannot be
// proven unchanged and its files must be saved by the system. When that save is not recorded on the failure
// path, the ended writer must not hold the task's workspace with no save until setup refuses every later run:
// the system still records the save, drops no file and releases nothing.
// Real PostgreSQL. The entries are the ones the failure path, Retry and a person's message, the orphan lease
// sweep, workspace reservation and the durable preservation work call.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceAuthoritySchema, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { preparePredecessorRetirementFallback, releaseUnchangedFallbackWorkspace } from "../heartbeat/predecessor-retirement-fallback.js";
import { proveRemoteWorkspaceUnchanged, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA } from "../remote-workspace-unchanged-proof.js";
import { readRemoteWorkspaceWriterHold, remoteWorkspaceHoldRefusesStart } from "../remote-workspace-writer-hold.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../workspace-restore-recovery-state.js";
import { endUnstartedNativeCoordinator, preserveNativeFailedWorkspace, preserveOrphanedNativeWorkspace,
  preserveTaskRemoteWorkspaceWriter, registerCancelledWorkspacePreservationWork } from "./native-failed-workspace-recovery.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-workspace-finalization-ownership.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";

const RETIREMENT_FAILURE = "The previous run's session on this sandbox could not be retired (runner_port_holder_owner_not_settled).";
const AUTHORITY_SCHEMA = remoteWorkspaceAuthoritySchema.shape.schema.value;
const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;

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
  async function resumedWriter(options: { endedAgoMs: number; claim: "spent" | "live" }) {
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
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      executionWorkspaceId: workspaceId, environmentId: environment!.id, provider: "sandbox-test", providerLeaseId,
      status: "active", leasePolicy: "reuse_by_environment", metadata: { remoteCwd, agentId } }).returning();
    await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId, issueId,
      phase: "workspace_config_freshness", status: "succeeded", startedAt, finishedAt: startedAt });
    return { companyId, issueId, runId, workspaceId, leaseId, providerLeaseId, predecessorRunId, finishedAt, run: run!, lease: lease! };
  }
  type Writer = Awaited<ReturnType<typeof resumedWriter>>;

  /** The failure path up to its save: the heartbeat's fallback, failRun's terminal write, and the refused release. */
  async function failBeforeProviderWork(f: Writer, resultJson: Record<string, unknown> = {
    stopReason: "adapter_failed", failureCause: "native_predecessor_retirement_unproven",
    executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, continuationScheduling: "refused" }) {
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
  async function expectSystemSave(f: Writer) {
    expect((await readRun(f)).resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.leaseId] } });
    const holds = await holdsOf(f);
    expect(holds).toHaveLength(1);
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

  it("a writer the failure path left without a save gets it from the durable preservation work", async () => {
    // An hour after the failure, past the workspace-busy cutoff.
    const f = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent" });
    const failed = await failBeforeProviderWork(f);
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

    await preservationPass();

    await expectSystemSave(f);
    await expectFilesKept(f);
    // The writer now holds the workspace only while its save runs: the next run waits for the save instead of failing setup.
    const after = await holdForNextRun(f);
    expect(after).toMatchObject({ kind: "held", writer: { runId: f.runId, ended: true } });
    expect(remoteWorkspaceHoldRefusesStart(after)).toBe(false);
    // Another pass, or a later Retry, records nothing twice.
    await preservationPass();
    await preserveTaskRemoteWorkspaceWriter(db, f.companyId, f.issueId);
    expect(await holdsOf(f)).toHaveLength(1);
  });

  it("the fallback's refusal ends the spent claim, so the failure path records the save at once", async () => {
    const f = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    const failed = await failBeforeProviderWork(f);
    // settlePredecessorRetirementFallback (run-completion.ts) on a refused release: nothing ran under this coordinator.
    expect(await endUnstartedNativeCoordinator(db, failed)).toBe(true);
    expect(await preserveNativeFailedWorkspace(db, failed, { allowPreterminal: true })).toBeTruthy();
    await expectSystemSave(f);
    await expectFilesKept(f);
    expect(remoteWorkspaceHoldRefusesStart(await holdForNextRun(f))).toBe(false);
  });

  it("a live owner fence is waited out, and an unproven run keeps its coordinator: nothing is ended or released", async () => {
    // The claim's lease is still live.
    const live = await resumedWriter({ endedAgoMs: 1_000, claim: "live" });
    await failBeforeProviderWork(live);
    // No record that the run did no provider work.
    const unproven = await resumedWriter({ endedAgoMs: WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS + 60_000, claim: "spent" });
    await failBeforeProviderWork(unproven, { stopReason: "adapter_failed", failureCause: "adapter_failed" });
    const claims = { live: (await coordinatorOf(live)).leaseOwner, unproven: (await coordinatorOf(unproven)).leaseOwner };

    await preservationPass();

    for (const [f, owner] of [[live, claims.live], [unproven, claims.unproven]] as const) {
      expect(await coordinatorOf(f)).toMatchObject({ phase: "observed", leaseOwner: owner });
      expect(await holdsOf(f)).toEqual([]);
      expect((await readRun(f)).resultJson?.workspaceRestoreFailure).toBeUndefined();
      await expectFilesKept(f);
    }
  });
});
