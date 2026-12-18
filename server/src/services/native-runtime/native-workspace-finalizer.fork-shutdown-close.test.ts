import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import {
  activityLog,
  agents,
  companies,
  completionContracts,
  controllerInstances,
  createDb,
  executionWorkspaces,
  executionWorkspaceSnapshots,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  issueRecoveryActions,
  projects,
  workspaceOperations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { proveControllerInstance } from "../controller-instance-lease.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { createSystemRecovery, exhaustedSystemRecoveryAction } from "../system-recovery-state.js";
import { readWorkspaceFailureCause } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { attemptNativeWorkspaceFinalization, resumeNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";
import { nativeWorkspaceFinalizationWork } from "./native-workspace-finalization-work.js";
import { reconcileNativeFinalizations } from "./native-finalization-reconciler.js";

describe("shutdown close workspace recovery", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let connectionString: string;
  let db: ReturnType<typeof createDb>;
  let workspaceRoot: string;

  const companyId = randomUUID();
  const foreignCompanyId = randomUUID();
  const agentId = randomUUID();
  const projectId = randomUUID();
  const foreignProjectId = randomUUID();

  async function seedRun(input: {
    executionWorkspaceId: string;
    title: string;
    runId?: string;
  }) {
    const issueId = randomUUID();
    const contractId = randomUUID();
    const runId = input.runId ?? randomUUID();
    const resultId = randomUUID();

    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: input.title,
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "native-workspace-finalizer-test-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { objective: input.title },
      canonicalSha256: `contract-${contractId}`,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "succeeded",
      runtimeMode: "native",
      nativeIssueId: issueId,
      completionContractId: contractId,
      runnerProfileJson: {
        nativeExecutionInput: {
          binding: { executionWorkspaceId: input.executionWorkspaceId },
        },
      },
    });
    await db.insert(nativeRunResults).values({
      id: resultId,
      companyId,
      issueId,
      runId,
      completionContractId: contractId,
      serverFingerprint: `result-${resultId}`,
      schemaStatus: "accepted",
      resultJson: {},
      canonicalSha256: `result-${resultId}`,
    });
    await db.insert(nativeRunFinalizations).values({
      companyId,
      issueId,
      runId,
      phase: "result_accepted",
      resultId,
    });
    return { issueId, runId };
  }

  beforeAll(async () => {
    workspaceRoot = await fs.mkdtemp(
      path.join(os.tmpdir(), "paperclip-native-workspace-finalizer-"),
    );
    vi.stubEnv("WORKSPACE_OPERATION_LOG_BASE_PATH", path.join(workspaceRoot, "operation-logs"));
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-shutdown-close-");
    connectionString = temporary.connectionString;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    db = createDb(connectionString, { maxConnections: 6 });

    await db.insert(companies).values([
      { id: companyId, name: "Native workspace owner", issuePrefix: "NWO" },
      {
        id: foreignCompanyId,
        name: "Foreign workspace owner",
        issuePrefix: "FWX",
      },
    ]);
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Native workspace agent",
      adapterType: "paperclip_runner",
      status: "running",
    });
    await db.insert(projects).values([
      {
        id: projectId,
        companyId,
        name: "Native workspace project",
        status: "active",
      },
      {
        id: foreignProjectId,
        companyId: foreignCompanyId,
        name: "Foreign workspace project",
        status: "active",
      },
    ]);
  }, 30_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    if (workspaceRoot) await fs.rm(workspaceRoot, { recursive: true, force: true });
    vi.unstubAllEnvs();
  });

  it.each(["repoHash=0123456789ab", "repo=#2 of 3"])("projects a saved refusal without rewriting its evidence: %s", async repository => {
    const { issueId, runId } = await seedRun({ executionWorkspaceId: randomUUID(), title: "Refused workspace save" });
    const refusal = `remote_workspace_archive_unsupported_git_setting: ${repository} key=remote.origin.partialclonefilter reason=filter_without_promisor`;
    const systemRecovery = { ...createSystemRecovery(runId), state: "exhausted" as const, failure: {
      code: "export_interrupted" as const, retryClass: "user_action_required" as const, evidenceFingerprint: runId,
      cause: { label: "unsupported_git_setting", code: null, status: null }, refusal,
    } };
    const message = exhaustedSystemRecoveryAction(systemRecovery);
    const evidence = { runId, systemRecovery, workspaceRecovery: { status: "blocked", message } };
    const hold = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog" as const,
      cause: "native_workspace_sync_out_retry_exhausted", fingerprint: runId, nextAction: message };
    const [row] = await db.insert(issueRecoveryActions).values({ ...hold, ownerType: "board", status: "active", evidence }).returning();
    const service = issueRecoveryActionService(db);
    const action = await service.getActiveForIssue(companyId, issueId);
    // A preserving write must merge the original row, not write the display copy back to it.
    const refreshed = await service.upsertSourceScoped({ ...hold, preserveExistingOwner: true });
    const [stored] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, row!.id));
    expect(stored!.evidence).toEqual(evidence);
    expect(action?.nextAction).toContain("Retry");
    const legacy = repository.startsWith("repoHash");
    for (const view of [action, refreshed]) {
      expect.soft(JSON.stringify(view)).not.toMatch(/repoHash|0123456789ab/);
      if (!legacy) expect(view?.evidence).toEqual(evidence);
    }
    expect(readWorkspaceFailureCause(refusal)).toBe(legacy ? null : refusal);
  });

  async function seedAbandonedCopyback() {
    const seeded = await seedRun({ executionWorkspaceId: randomUUID(), title: "Accepted yield, abandoned copyback" });
    const owner = { token: randomUUID(), hostname: "replaced-controller", pid: 2,
      processStartedAt: "2026-10-10T00:02:55.560Z", controllerBootId: randomUUID() };
    await db.update(heartbeatRuns).set({ status: "running", nativePhase: "workspace_finalizing",
      runnerProfileJson: { nativeWorkspaceFinalizationOwner: owner, preserved: "workspace descriptor" },
    }).where(eq(heartbeatRuns.id, seeded.runId));
    await db.update(issues).set({ executionRunId: seeded.runId }).where(eq(issues.id, seeded.issueId));
    await db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing" }).where(eq(nativeRunFinalizations.runId, seeded.runId));
    const recovery = issueRecoveryActionService(db);
    const hold = { companyId, sourceIssueId: seeded.issueId, kind: "active_run_watchdog" as const,
      ownerType: "board" as const, cause: "native_workspace_finalization_owner_unverified",
      fingerprint: nativeSha256({ runId: seeded.runId, owner }), evidence: { runId: seeded.runId, owner }, maxAttempts: 1,
      nextAction: "Verify the previous controller and its workspace-copyback processes have stopped. Resume workspace finalization without another provider turn." };
    const action = await recovery.upsertSourceScoped(hold);
    await recovery.upsertSourceScoped(hold);
    return { ...seeded, owner, actionId: action.id, companyId, db, ownerToken: owner.token,
      actorId: "operator", controllerAndCopybackStopped: true as const,
      stopEvidence: "Deployment platform confirms the exact old container and all its processes exited." };
  }

  /** A remote save's receipt left by a server that is gone (seedAbandonedCopyback's owner: another host,
   * unless `owner` names this one). `committed`: its final save committed and cleanup cleared the location. */
  async function seedRemoteSave(input: { owner?: Record<string, unknown>; authority?: Record<string, unknown>;
    hostCopyback?: boolean; committed?: boolean } = {}) {
    const seed = await seedAbandonedCopyback();
    const owner = { ...seed.owner, ...input.owner };
    const workspaceId = randomUUID(), leaseId = randomUUID(), environmentId = randomUUID();
    const location = { environmentId, leaseId, providerLeaseId: "sandbox-of-stopped-server", remoteCwd: "/workspace" };
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, projectId, name: "Remote save in flight",
      mode: "isolated_workspace", strategyType: "project_primary" });
    let snapshotId: string | null = null;
    if (input.committed) {
      const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: seed.runId,
        issueId: seed.issueId, phase: "remote_workspace_snapshot", status: "succeeded", metadata: { boundary: "final", epoch: 1 } }).returning();
      const [snapshot] = await db.insert(executionWorkspaceSnapshots).values({ companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: save.id, sourceRunId: seed.runId, generation: 1, epoch: 1, status: "committed",
        objectKey: `workspace-snapshots/${workspaceId}/1`, sha256: "c".repeat(64), byteSize: 1, manifestDigest: "d".repeat(64) }).returning();
      snapshotId = snapshot.id;
      await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, seed.issueId));
    }
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId,
      source: { kind: "empty" }, location: input.committed ? null : location, writerRunId: input.committed ? null : seed.runId,
      dirty: !input.committed, ...input.authority } } }).where(eq(executionWorkspaces.id, workspaceId));
    const remoteWorkspace = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
      providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd, epoch: 1,
      state: input.committed ? "saved" : "prepared", snapshotId };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: owner, remoteWorkspace,
      ...(input.hostCopyback ? { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared" } } : {}) } })
      .where(eq(heartbeatRuns.id, seed.runId));
    if (input.owner) await db.update(issueRecoveryActions).set({ fingerprint: nativeSha256({ runId: seed.runId, owner }),
      evidence: { runId: seed.runId, owner } }).where(eq(issueRecoveryActions.id, seed.actionId));
    return { ...seed, owner, workspaceId, remoteWorkspace,
      input: { db, companyId, runId: seed.runId, recoverAcceptedRemoteSnapshot: true } };
  }
  const recordBoot = (owner: { controllerBootId: string; pid: number }, state: Partial<typeof controllerInstances.$inferInsert>) =>
    db.insert(controllerInstances).values({ bootId: owner.controllerBootId, processSpace: "previous-server-space", pid: owner.pid,
      leaseExpiresAt: new Date(), ...state });
  const stopVerified = async (runId: string) => (await db.select().from(activityLog).where(and(eq(activityLog.runId, runId),
    eq(activityLog.action, "issue.workspace_owner_stop_verified"))))[0]?.details;

  it("honors a live boot lease before acting on same-host PID evidence", async () => {
    const seeded = await seedRun({ executionWorkspaceId: randomUUID(), title: "Dead copyback controller" });
    await db.insert(workspaceOperations).values({ companyId, heartbeatRunId: seeded.runId,
      issueId: seeded.issueId, phase: "workspace_finalize", status: "succeeded" });
    const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
    await once(child, "spawn");
    const startedAt = await readProcessStartedAt(child.pid!);
    expect(startedAt).toBeTruthy();
    const exited = once(child, "close");
    child.kill("SIGTERM"); await exited;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: {
      token: randomUUID(), hostname: os.hostname(), pid: child.pid, processStartedAt: startedAt,
    } } }).where(eq(heartbeatRuns.id, seeded.runId));
    expect(await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId: seeded.runId }, async () => "recovered"))
      .toEqual({ acquired: true, value: "recovered" });

    // A remote save's receipt from another server boot in this PID space (one process): a dead PID, or one that
    // now reads as a later process, is the proof, but never over that boot's live lease (a clock step moves
    // /proc/stat btime and with it every start time read later), and never without a recorded PID space.
    const identity = await currentNativeControllerIdentity();
    const live = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
    await once(live, "spawn");
    try {
      // This live process, read after btime moved 2 s forward: it seems to have started 2 s after its stamp.
      const shifted = new Date(Date.parse((await readProcessStartedAt(live.pid!))!) - 2_000).toISOString();
      const here = { hostname: os.hostname(), hostHash: identity.hostHash };
      for (const [owner, lease, expected] of [
        [{ ...here, pid: child.pid, processStartedAt: startedAt }, true, "busy"],
        [{ ...here, pid: child.pid, processStartedAt: startedAt }, false, "pid_dead"],
        [{ ...here, pid: live.pid, processStartedAt: shifted }, true, "busy"],
        [{ ...here, pid: live.pid, processStartedAt: shifted }, false, "pid_reused"],
        [{ hostname: os.hostname(), pid: child.pid, processStartedAt: startedAt }, false, "owner_unverified"],
      ] as const) {
        const save = await seedRemoteSave({ owner });
        if (lease) await recordBoot(save.owner, { processSpace: identity.hostHash, leaseExpiresAt: new Date(Date.now() + 60_000) });
        const outcome = await withNativeWorkspaceFinalizationOwnership(save.input, async () => "saved");
        if (expected === "busy" || expected === "owner_unverified") {
          expect(outcome).toEqual({ acquired: false, reason: expected });
          expect(await stopVerified(save.runId)).toBeUndefined();
        } else {
          expect(outcome).toEqual({ acquired: true, value: "saved" });
          expect(await stopVerified(save.runId)).toEqual({ controllerProof: { reason: expected, previousBootId: save.owner.controllerBootId } });
        }
      }
    } finally {
      const closed = once(live, "close");
      live.kill("SIGTERM");
      await closed;
    }
  });

  it("holds a remote receipt through lease grace after a matching attempt touched it", async () => {
    const identity = await currentNativeControllerIdentity();
    // A start stamp that appears older than this process would otherwise permit PID-reuse proof.
    const processStartedAt = new Date(Date.parse((await readProcessStartedAt(process.pid))!) - 2_000).toISOString();
    const save = await seedRemoteSave({ owner: { hostname: os.hostname(), hostHash: identity.hostHash,
      pid: process.pid, processStartedAt } });
    await recordBoot(save.owner, { processSpace: identity.hostHash, leaseExpiresAt: new Date(Date.now() - 5_000) });
    const [attempt] = await db.insert(workspaceOperations).values({ companyId, heartbeatRunId: save.runId,
      issueId: save.issueId, executionWorkspaceId: save.workspaceId, phase: "workspace_finalize", status: "running",
      metadata: { finalizeOwner: { bootId: save.owner.controllerBootId } } }).returning();
    expect(await proveControllerInstance(db, save.owner.controllerBootId, attempt.updatedAt, { readOnly: true })).toBe("grace");
    const work = vi.fn(async () => "must not start a concurrent save");
    expect(await withNativeWorkspaceFinalizationOwnership(save.input, work)).toEqual({ acquired: false, reason: "busy" });
    expect(work).not.toHaveBeenCalled();
    expect(await stopVerified(save.runId)).toBeUndefined();
  });

  it("uses confirmed boot stops and workspace authority to recover a remote save", async () => {
    const seeded = await seedRun({ executionWorkspaceId: randomUUID(), title: "Foreign copyback controller" });
    const owner = { token: randomUUID(), hostname: "other-controller.invalid", pid: 42, processStartedAt: new Date().toISOString() };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: owner } }).where(eq(heartbeatRuns.id, seeded.runId));
    const work = vi.fn();
    expect(await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId: seeded.runId }, work)).toEqual({ acquired: false, reason: "owner_unverified" });
    expect(work).not.toHaveBeenCalled();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, seeded.issueId));
    expect(action).toMatchObject({ ownerType: "board", cause: "native_workspace_finalization_owner_unverified", wakePolicy: null, evidence: { runId: seeded.runId, owner } });
    expect(action.nextAction).toContain("confirm that the previous server stopped");
    expect(action.nextAction).not.toMatch(/\bverify\b/i);
    await expect(withNativeWorkspaceFinalizationOwnership({ db, companyId: foreignCompanyId, runId: seeded.runId }, work))
      .rejects.toThrow("native_workspace_finalization_binding_missing");
    const [held] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    expect(held.runnerProfileJson?.nativeWorkspaceFinalizationOwner).toEqual(owner);

    // A remote save left running by a server that stopped on another host (one process here):
    // the board waits only until that boot is proven gone; its own clean-stop record settles it.
    const remote = await seedRemoteSave();
    const { remoteWorkspace } = remote;
    // No record of that boot yet: still the board's.
    expect(await withNativeWorkspaceFinalizationOwnership(remote.input, work)).toEqual({ acquired: false, reason: "owner_unverified" });
    await recordBoot(remote.owner, { leaseExpiresAt: new Date(Date.now() + 60_000) });
    expect(await withNativeWorkspaceFinalizationOwnership(remote.input, work)).toEqual({ acquired: false, reason: "busy" });
    // A lapsed lease alone, with no stop record and no fence, proves nothing.
    await db.update(controllerInstances).set({ leaseExpiresAt: new Date(Date.now() - 60_000) })
      .where(eq(controllerInstances.bootId, remote.owner.controllerBootId));
    expect(await withNativeWorkspaceFinalizationOwnership(remote.input, work)).toEqual({ acquired: false, reason: "owner_unverified" });
    await db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, remote.owner.controllerBootId));
    expect(await withNativeWorkspaceFinalizationOwnership(remote.input, async () => "saved again")).toEqual({ acquired: true, value: "saved again" });
    expect(work).not.toHaveBeenCalled();
    expect(await stopVerified(remote.runId)).toEqual({ controllerProof: { reason: "controller_stopped", previousBootId: remote.owner.controllerBootId } });
    const [resuming] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, remote.actionId));
    expect(resuming.evidence?.workspaceOwnerRecovery).toEqual({ state: "resuming" });
    const [released] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, remote.runId));
    expect(released.runnerProfileJson).toEqual({ remoteWorkspace });

    // A boot another server fenced after its lease lapsed is gone as well.
    const fenced = await seedRemoteSave();
    await recordBoot(fenced.owner, { fencedAt: new Date(), fencedByEpoch: 1 });
    expect(await withNativeWorkspaceFinalizationOwnership(fenced.input, async () => "saved")).toEqual({ acquired: true, value: "saved" });
    expect(await stopVerified(fenced.runId)).toEqual({ controllerProof: { reason: "controller_fenced", previousBootId: fenced.owner.controllerBootId } });

    // The proof stands only for a remote save whose workspace still holds this run's authority (same epoch, this
    // run writing), and never for a host copyback: those stay with the board even after the boot stopped.
    for (const changed of [{ authority: { epoch: 2 } }, { authority: { writerRunId: randomUUID() } }, { hostCopyback: true }]) {
      const other = await seedRemoteSave(changed);
      await recordBoot(other.owner, { stoppedAt: new Date() });
      expect(await withNativeWorkspaceFinalizationOwnership(other.input, work)).toEqual({ acquired: false, reason: "owner_unverified" });
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, other.runId)))[0].runnerProfileJson?.nativeWorkspaceFinalizationOwner)
        .toEqual(other.owner);
    }

    // The claim rechecks that authority under the workspace row lock: a writer that takes the workspace
    // while the proof is being decided wins, and the old receipt stays.
    const raced = await seedRemoteSave();
    await recordBoot(raced.owner, { stoppedAt: new Date() });
    const holder = createDb(connectionString, { maxConnections: 1 });
    let claim!: Promise<unknown>;
    try {
      await holder.transaction(async tx => {
        const [row] = await tx.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, raced.workspaceId)).for("update");
        let settled = false;
        claim = withNativeWorkspaceFinalizationOwnership(raced.input, work).finally(() => { settled = true; });
        // Wait until the claim queues behind this row lock (or ends without taking it).
        await vi.waitFor(async () => {
          const waiting = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
            and wait_event_type = 'Lock' and query like '%execution_workspaces%' and pid <> pg_backend_pid()`);
          expect(settled || waiting.length > 0).toBe(true);
        }, { timeout: 5_000, interval: 20 });
        await tx.update(executionWorkspaces).set({ metadata: { remoteWorkspace: {
          ...(row.metadata?.remoteWorkspace as Record<string, unknown>), epoch: 2, writerRunId: randomUUID() } } })
          .where(eq(executionWorkspaces.id, raced.workspaceId));
      });
      expect(await claim).toEqual({ acquired: false, reason: "binding_changed" });
      expect(work).not.toHaveBeenCalled();
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, raced.runId)))[0].runnerProfileJson?.nativeWorkspaceFinalizationOwner)
        .toEqual(raced.owner);
    } finally { await claim?.catch(() => undefined); await holder.$client.end({ timeout: 1 }); }

  });

  it("records an already committed remote save on a single process", async () => {
    // A save that committed before its server stopped, whose sandbox and location are gone since: the next
    // owner records that committed save as the receipt (one process, as with several).
    const committed = await seedRemoteSave({ committed: true });
    await recordBoot(committed.owner, { stoppedAt: new Date() });
    expect(await resumeNativeWorkspaceFinalization({ db, runId: committed.runId })).toMatchObject({ status: "succeeded",
      metadata: { remoteWorkspace: { snapshotId: committed.remoteWorkspace.snapshotId, sha256: "c".repeat(64) } } });
    expect(await stopVerified(committed.runId)).toEqual({ controllerProof: { reason: "controller_stopped", previousBootId: committed.owner.controllerBootId } });
  });

  it("leaves failed work uncounted after stop but joins settlement already in progress", async () => {
    const workspaceId = randomUUID();
    const binding = { pluginId: randomUUID(), projectId, executionWorkspaceId: workspaceId, projectWorkspaceId: randomUUID(),
      sourceRevision: "fixture-revision", workspaceRef: "provider:removed-plugin" };
    const [unavailable, healthy] = await db.insert(executionWorkspaces).values([
      { id: workspaceId, companyId, projectId, name: "Removed plugin", providerType: "plugin", providerRef: binding.workspaceRef,
        mode: "isolated_workspace", strategyType: "git_worktree", branchName: "task-branch", metadata: { workspaceProvider: binding } },
      { companyId, projectId, name: "Healthy task", providerType: "adapter_managed", cwd: "/workspaces/healthy-task",
        mode: "shared_workspace", strategyType: "project_primary", metadata: { runnerTaskWorkspaceOwner: { agentId } } },
    ]).returning();
    const blocked = await seedRun({ executionWorkspaceId: unavailable.id, title: "Removed plugin", runId: `0${randomUUID().slice(1)}` });
    const ready = await seedRun({ executionWorkspaceId: healthy.id, title: "Healthy finalization", runId: `f${randomUUID().slice(1)}` });
    await expect(reconcileNativeFinalizations(db, [blocked.runId, ready.runId])).resolves.toBeDefined();
    expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, ready.runId)))
      .toMatchObject([{ status: "succeeded" }]);
    const coordinator = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, blocked.runId))
      .then(([row]) => row);
    expect(await coordinator()).toMatchObject({
      phase: "retryable_failure", nextAttemptAt: expect.any(Date),
      failureCode: "native_workspace_sync_out_failed", failureDetail: { workspaceFinalizeAttempt: 1 },
    });

    let settling: { entered: () => void; held: Promise<void> } | null = null;
    const onWorkspaceSettled = vi.fn(async () => { if (settling) { settling.entered(); await settling.held; } });
    let inFlight: { started: () => void; held: Promise<void> } | null = null;
    const tracked: Array<Promise<unknown>> = [];
    const work = nativeWorkspaceFinalizationWork(db, { onWorkspaceSettled, track: attempt => { tracked.push(attempt); },
      attempt: async input => {
        if (inFlight) { inFlight.started(); await inFlight.held; }
        return attemptNativeWorkspaceFinalization(input);
      } });
    const due = async () => {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, blocked.runId));
      return (await work.load({ companyId, runId: blocked.runId }))[0];
    };
    expect(await work.check(await due())).toEqual(expect.objectContaining({ id: blocked.runId }));
    expect(await coordinator()).toMatchObject({ phase: "retryable_failure", failureDetail: { workspaceFinalizeAttempt: 2 } });

    // A stop while the last attempt is in flight: the worker stops waiting at once. The attempt goes on,
    // but a failure it ends with after the stop is not counted (the stop itself can cause it): the run
    // keeps its last attempt for the next owner, and shutdown can see the attempt end.
    let release!: () => void, started!: () => void;
    const begun = new Promise<void>(resolve => { started = resolve; });
    inFlight = { started, held: new Promise<void>(resolve => { release = resolve; }) };
    const stopping = new AbortController();
    const stopped = work.check(await due(), stopping.signal);
    // Attach the rejection handler before aborting. On an unbounded stop, still let the
    // attempt finish in cleanup so the test cannot strand database work.
    let stoppedWaiting = false;
    void stopped.catch(() => { stoppedWaiting = true; });
    try {
      await begun;
      stopping.abort();
      await new Promise<void>(resolve => setImmediate(resolve));
      expect(stoppedWaiting).toBe(true);
      await expect(stopped).rejects.toThrow("Native workspace finalization stopped");
    } finally {
      release();
      await stopped.catch(() => undefined);
    }
    expect(tracked).toHaveLength(2);
    await expect(tracked[1]).resolves.toBeNull();
    expect(onWorkspaceSettled).not.toHaveBeenCalled();
    expect(await coordinator()).toMatchObject({ phase: "retryable_failure", failureDetail: { workspaceFinalizeAttempt: 2 } });
    inFlight = null;

    // The next attempt ends before a stop: a stop that arrives while it records its failure and settles
    // the run stops waiting, but shutdown still waits for that settlement (the tracked work).
    let settled!: () => void, entered!: () => void;
    const settlementBegun = new Promise<void>(resolve => { entered = resolve; });
    settling = { entered, held: new Promise<void>(resolve => { settled = resolve; }) };
    const stoppingAgain = new AbortController();
    const last = work.check(await due(), stoppingAgain.signal);
    try {
      await settlementBegun;
      stoppingAgain.abort();
      await expect(last).rejects.toThrow("Native workspace finalization stopped");
      let trackedSettled = false;
      void tracked[2]!.then(() => { trackedSettled = true; });
      await new Promise(resolve => setImmediate(resolve));
      expect(trackedSettled).toBe(false);
    } finally {
      settled();
      await last.catch(() => undefined);
    }
    await expect(tracked[2]).resolves.toBeNull();
    expect(await coordinator()).toMatchObject({ phase: "terminal_failure", failureDetail: { workspaceFinalizeAttempt: 3 } });
    expect(onWorkspaceSettled).toHaveBeenCalledExactlyOnceWith({ runId: blocked.runId, companyId, agentId, succeeded: false });
    expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, blocked.runId))).toHaveLength(0);
  });

});
