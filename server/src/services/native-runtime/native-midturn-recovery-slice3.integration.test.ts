import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import {
  agentWakeupRequests,
  environmentLeases,
  environments,
  executionWorkspaces,
  executionWorkspaceSnapshots,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issues,
  nativeHarnessBackups,
  nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { buildNativeContinuationPrompt } from "./native-continuation.js";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  DurablePrpControlPlane,
  captureLegacyDurablePrpCheckpoint,
} from "../../vendor/paperclip-runner/index.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createReusableLeaseHandoff } from "../environment-lease-handoff.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import {
  findNativeSessionResumeRun,
  nativeToolContractFingerprintForTarget,
} from "./native-session-resume.js";
import { resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import {
  isHarnessBackupIntegrityError,
  nativeHarnessBackupCursorConflict,
  nativeSessionFailureDisposition,
  nativeSessionFailureSourceCode,
  nativeSessionRecoveryProjection,
} from "./native-session-executor.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import {
  insertMigratedNativeRunnerCheckpoint,
  restoreNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";
import {
  nativeHarnessBackupOwner,
  persistNativeHarnessBackup,
  restoreDurableNativeHarnessBackup,
  restorePinnedNativeHarnessBackup,
} from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import {
  NATIVE_LOSS_CANDIDATE_UNUSABLE,
  NativeLossCandidateUnusableError,
  PI_HISTORY_BRANCH_BINDING_KEY,
  PI_HISTORY_BRANCH_BINDING_SCHEMA,
  buildPiHistoryBranchBinding,
  consumeMidTurnBoxLossOnHandoff,
  electMidTurnRecoveryOutcome,
  parsePiHistorySettledReceiptClaim,
  persistPiHistoryBranchBinding,
  proveMidTurnBoxLoss,
  resolveResumeAfterLoss,
} from "./native-midturn-loss.js";
import {
  attemptMidTurnReselectSuccessorInTx,
  materializeMidTurnReselectedSuccessorRun,
  quarantineRetiredMidTurnControllerRoot,
  reselectMidTurnLossAfterCandidateUnusable,
  settleMidTurnBoxLoss,
  settleUnsettledMidTurnBoxLossForScope,
} from "./native-midturn-settlement.js";

/**
 * Slice 3 end-to-end RED -> GREEN proof (G0):
 * Proves every Slice 0 RED gate turning GREEN through the real §1 producer (`settleMidTurnBoxLoss`),
 * §4.1/§4.3 resume + controller projection + quarantine, §4.2 pinned historical R backup restore,
 * §4.5 retired-source exclusions (direct & warm-reused tip), and §3.4 consume-on-handoff.
 */
describeEmbeddedPostgres("Slice 3: end-to-end RED->GREEN across §1, §4.1-§4.5, and consume-on-handoff", () => {
  const environment = nativeRestartFixture();
  const tempDirs: string[] = [];

  afterEach(async () => {
    vi.unstubAllEnvs();
    for (const dir of tempDirs.splice(0)) {
      await removeNativeHarnessBackup(dir).catch(() => rm(dir, { recursive: true, force: true }));
    }
  });

  it("RED-1, RED-2, RED-3 (warm tip) all turn GREEN after settleMidTurnBoxLoss + quarantineRetiredMidTurnControllerRoot", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    // Mark seedRun's own initial running run terminal so it does not hold active_owner.
    await db.update(heartbeatRuns)
      .set({ status: "failed", finishedAt: new Date(Date.now() - 400_000) })
      .where(eq(heartbeatRuns.id, f.runId));

    const envId = randomUUID();
    const workspaceId = randomUUID();
    const normalizedSessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const piSessionId = randomUUID();
    const runAId = randomUUID();
    const runBId = randomUUID();
    const runCId = randomUUID();
    const leaseAId = randomUUID();
    const leaseBId = randomUUID();
    const boxB1 = `bx_lost_${randomUUID().slice(0, 8)}`;
    const boxB3 = `bx_next_${randomUUID().slice(0, 8)}`;
    const remoteRootA = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseAId}`;
    const scopeDigest = createHash("sha256").update(`${companyId}:${issueId}:${normalizedSessionId}`).digest("hex");
    const manifestSha256 = `sha256:${"a".repeat(64)}`;
    const now = Date.now();
    const at = (s: number) => new Date(now + s * 1000);

    await db.insert(environments).values({
      id: envId,
      name: `env-${envId.slice(0, 8)}`,
      driver: "sandbox",
      status: "active",
      config: {},
    });

    const execA = buildNativeExecutionInput({
      companyId,
      runId: runAId,
      issue: { id: issueId, identifier: "SL3-1", title: "Slice 3", description: "Test", workMode: "standard" },
      taskPrompt: "Remember codeword",
      agentId,
      workspace: { id: workspaceId, cwd: remoteRootA, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId,
      provider: "pi_rpc",
      completionContract: {
        id: "70000000-0000-4000-8000-000000000007",
        sha256: `sha256:${"a".repeat(64)}`,
        schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Slice 3", criteria: [{ id: "objective", requirement: "Done" }] },
      },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    const fingerprint = nativeToolContractFingerprintForTarget("remote", "pi_rpc");
    const checkpointA = {
      schema: "paperclip.native-session-checkpoint.v1",
      driverKind: "pi_rpc",
      sessionId: piSessionId,
      providerSessionId: piSessionId,
      workingDirectory: remoteRootA,
      identity: { companyId, issueId, agentId, runId: runAId, sessionId: normalizedSessionId },
      cursor: { sourceInstanceId: runnerInstanceId, sourceSeq: 119 },
    };

    await db.insert(heartbeatRuns).values([
      {
        id: runAId,
        companyId,
        agentId,
        status: "succeeded",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        sessionIdAfter: piSessionId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-300),
        startedAt: at(-295),
        finishedAt: at(-250),
        runnerProfileJson: {
          nativeExecutionInput: execA,
          nativeToolContractFingerprint: fingerprint,
          sessionCheckpoint: checkpointA,
        },
      },
      {
        id: runBId,
        companyId,
        agentId,
        status: "failed",
        errorCode: "native_runner_process_exited",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-120),
        startedAt: at(-115),
        finishedAt: at(-60),
        runnerProfileJson: {
          nativeExecutionInput: { ...execA, binding: { ...execA.binding, runId: runBId } },
          nativeToolContractFingerprint: fingerprint,
          sessionCheckpoint: {
            ...checkpointA,
            identity: { ...checkpointA.identity, runId: runBId },
            cursor: { sourceInstanceId: runnerInstanceId, sourceSeq: 145 },
          },
        },
      },
      {
        id: runCId,
        companyId,
        agentId,
        status: "running",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-10),
        startedAt: at(-5),
        runnerProfileJson: {},
      },
    ]);

    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: runAId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", createdAt: at(-290) },
      { companyId, runId: runBId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", createdAt: at(-110) },
    ]);

    const stampA = {
      schema: "paperclip.native-harness-backup-stamp.v2",
      sessionScopeSha256: scopeDigest,
      normalizedSessionId,
      runnerInstanceId,
      manifestSha256,
      sourceProviderLeaseId: boxB1,
      authorizedProviderLeaseId: boxB1,
      completedAt: at(-250).toISOString(),
    };

    const acquiredA = at(-295);
    const acquiredB = at(-118);
    const handoff = createReusableLeaseHandoff(
      {
        id: leaseAId, companyId, environmentId: envId, executionWorkspaceId: null, issueId,
        heartbeatRunId: runAId, provider: "sandbox", providerLeaseId: boxB1, metadata: { agentId }, acquiredAt: acquiredA,
      },
      {
        id: leaseBId, companyId, environmentId: envId, executionWorkspaceId: null, issueId,
        heartbeatRunId: runBId, provider: "sandbox", providerLeaseId: boxB1, metadata: { agentId }, acquiredAt: acquiredB,
      },
    );
    await db.insert(environmentLeases).values([
      {
        id: leaseAId, companyId, environmentId: envId, issueId, heartbeatRunId: runAId,
        provider: "sandbox", providerLeaseId: boxB1, leasePolicy: "reuse_by_environment",
        status: "expired", acquiredAt: acquiredA, releasedAt: acquiredB, cleanupStatus: "success",
        metadata: { agentId, nativeHarnessBackup: stampA, reusableLeaseSuccessor: handoff },
      },
      {
        id: leaseBId, companyId, environmentId: envId, issueId, heartbeatRunId: runBId,
        provider: "sandbox", providerLeaseId: boxB1, leasePolicy: "reuse_by_environment",
        status: "expired", acquiredAt: acquiredB, releasedAt: at(-60), cleanupStatus: "success",
        metadata: {
          agentId,
          nativeHarnessBackup: stampA,
          reusableLeasePredecessor: handoff,
          remoteExecutionTermination: {
            schema: "paperclip.remote-termination.v1",
            companyId, runId: runBId, leaseId: leaseBId,
            provider: "sandbox", providerLeaseId: boxB1,
            state: "destroyed", confirmedAt: at(-65).toISOString(),
          },
        },
      },
    ]);
    const [leaseBRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseBId));
    expect(hasRemoteTerminationReceipt(leaseBRow!)).toBe(true);

    await db.insert(nativeHarnessBackups).values({
      companyId, issueId, runId: runAId, scopeDigest, manifestSha256,
      status: "current", reference: { objectKey: "test/m-a.enc" },
    });

    await db.insert(executionWorkspaces).values({
      id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace", strategyType: "sandbox",
      name: "slice3-ws", cwd: `/workspaces/${workspaceId}`, providerType: "sandbox", providerRef: remoteRootA,
      status: "active",
      metadata: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1", epoch: 1, dirty: true, source: { kind: "empty" },
          snapshotId: null, writerRunId: runBId,
          location: { environmentId: envId, leaseId: leaseBId, providerLeaseId: boxB1, remoteCwd: remoteRootA },
        },
      },
    });

    // Seed REAL DB controller checkpoints for A (acked=119) and B (acked=145).
    const scratch = await mkdtemp(path.join(os.tmpdir(), "midturn-slice3-"));
    tempDirs.push(scratch);
    const makeCp = (runId: string, ackedSourceSeq: number) => {
      const cp = new DurablePrpControlPlane({
        stateDirectory: path.join(scratch, `cp-${runId}`),
        expectedRunnerVersion: "1.0.0",
        expectedRunnerDigest: `sha256:${"0".repeat(64)}`,
        identity: {
          runId, runnerInstanceId, environmentLeaseId: leaseAId,
          normalizedSessionId, turnId: `turn-${runId}`, itemId: `item-${runId}`,
        },
      });
      return captureLegacyDurablePrpCheckpoint(
        JSON.stringify({ ...cp.store.state, ackedSourceSeq }),
        { runId, runnerInstanceId, normalizedSessionId },
        { version: "1.0.0", digest: `sha256:${"0".repeat(64)}` },
      );
    };
    await db.transaction(async tx => {
      await insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: runAId }, makeCp(runAId, 119));
      await insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: runBId }, makeCp(runBId, 145));
    });

    // BEFORE §1 settlement (RED): selection stops at B, retired-source refuses M_A!
    expect((await findNativeSessionResumeRun(db, {
      companyId, agentId, issueId, normalizedSessionId, currentRunId: runCId, beforeCreatedAt: at(-10),
    }))?.id).toBe(runBId);
    expect(await retiredSourceAuthorizesNativeBackupRestore(db, {
      companyId, currentRunId: runCId, normalizedSessionId,
      manifest: { sourceProviderLeaseId: boxB1, runnerInstanceId, normalizedSessionId },
      manifestSha256, targetProviderLeaseId: boxB3,
    })).toBe(false);

    // RUN §1 PRODUCER (`settleMidTurnBoxLoss`): proves loss, elects exact(A), persists disposition, abandons dirty workspace!
    const settled = await settleMidTurnBoxLoss(db, {
      companyId,
      issueId,
      lostRunId: runBId,
      workspaceId,
      interruptedInputs: [{ kind: "wake", id: "comment-b1", revision: "r1" }],
    });
    expect(settled.settled).toBe(true);
    if (!settled.settled) return;
    expect(settled.disposition.outcome).toMatchObject({ kind: "exact", targetRunId: runAId, providerSessionId: piSessionId });
    expect(settled.workspaceAbandonment).toMatchObject({ abandoned: true, abandonedEpoch: 1, epoch: 2 });

    // GREEN-1 (RED-1 fixed): findNativeSessionResumeRun now crosses lost B directly to A!
    const selectedAfter = await findNativeSessionResumeRun(db, {
      companyId, agentId, issueId, normalizedSessionId, currentRunId: runCId, beforeCreatedAt: at(-10),
    });
    expect(selectedAfter?.id).toBe(runAId);

    // GREEN-2 (RED-2 fixed — §4.3): quarantine hot B controller root -> restore A's DB checkpoint -> ZERO cursor conflict!
    const stateRoot = path.join(scratch, "active-state");
    expect(await restoreNativeRunnerCheckpoint(db, { companyId, issueId, runId: runBId }, stateRoot, normalizedSessionId)).not.toBeNull();
    const backupRoot = path.join(scratch, "backup-m-a");
    await mkdir(path.join(backupRoot, "runner"), { recursive: true });
    await writeFile(path.join(backupRoot, "runner", "runner-state.json"), JSON.stringify({ runnerInstanceId, nextSourceSeq: 120 }));
    // Stale hot B root conflicts before quarantine...
    expect(nativeHarnessBackupCursorConflict({ backupRoot, stateRoot })).toContain("native_event_replay_conflict");
    // Quarantine preserves B's state out of active stateRoot without deleting it!
    const quarantined = await quarantineRetiredMidTurnControllerRoot(stateRoot, runBId);
    expect(quarantined.quarantined).toBe(true);
    expect(quarantined.movedEntries).toContain("control-plane");
    // Rehydrate A's authenticated DB checkpoint -> ZERO cursor conflict!
    expect(await restoreNativeRunnerCheckpoint(db, { companyId, issueId, runId: runAId }, stateRoot, normalizedSessionId)).not.toBeNull();
    expect(nativeHarnessBackupCursorConflict({ backupRoot, stateRoot })).toBeNull();
    // And B's quarantined evidence is still preserved untouched on disk!
    const preserved = JSON.parse(await readFile(path.join(quarantined.quarantineDir!, "control-plane", "control-plane-state.json"), "utf8"));
    expect(preserved.ackedSourceSeq).toBe(145);

    // GREEN-3 (RED-3 fixed — §4.5): retiredSourceAuthorizesNativeBackupRestore with bound midTurnLossExcludedRunIds returns TRUE!
    expect(await retiredSourceAuthorizesNativeBackupRestore(db, {
      companyId, currentRunId: runCId, normalizedSessionId,
      manifest: { sourceProviderLeaseId: boxB1, runnerInstanceId, normalizedSessionId },
      manifestSha256, targetProviderLeaseId: boxB3,
      midTurnLossExcludedRunIds: settled.disposition.excludedLostRunIds,
    })).toBe(true);
    // Negative guard: passing a non-terminal (running) run id in exclusions fails closed -> FALSE!
    expect(await retiredSourceAuthorizesNativeBackupRestore(db, {
      companyId, currentRunId: randomUUID(), normalizedSessionId,
      manifest: { sourceProviderLeaseId: boxB1, runnerInstanceId, normalizedSessionId },
      manifestSha256, targetProviderLeaseId: boxB3,
      midTurnLossExcludedRunIds: [runBId, runCId],
    })).toBe(false);

    // GREEN-4 (§3.4): consume on confirmed handoff to C marks incident consumed for later runs while C still sees it.
    expect(await consumeMidTurnBoxLossOnHandoff(db, { companyId, lostRunId: runBId, consumedByRunId: runCId })).toBe(true);
    expect((await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runCId,
    })).kind).toBe("exact");
    // After C completes, next run D sees `ordinary`.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at(-1) }).where(eq(heartbeatRuns.id, runCId));
    expect(await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: randomUUID(),
    })).toEqual({ kind: "ordinary" });
  }, 60_000);

  it("GREEN-5 (RED-5 fixed — §4.2 S4 historical rewind): restorePinnedNativeHarnessBackup restores retained superseded R into private dir without flipping global current", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const f = await environment.seedRun(randomUUID());
    const { companyId, runtimeRoot, successor } = environment.current;
    await f.db.update(nativeRunFinalizations).set({
      controllerBootId: successor.bootId,
      controllerGeneration: 1,
      leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000),
    }).where(eq(nativeRunFinalizations.runId, f.runId));

    const owner = await nativeHarnessBackupOwner(f.db, {
      companyId, issueId: f.issueId, runId: f.runId, bootId: successor.bootId,
    });
    const home = path.join(runtimeRoot, randomUUID());
    const backupSrc = path.join(home, "failover-backups", "current");
    tempDirs.push(home);
    await mkdir(path.join(backupSrc, "runner", "pi-sessions"), { recursive: true });
    const identity = { normalizedSessionId: randomUUID(), providerSessionId: randomUUID(), provider: "pi_rpc" };
    await writeFile(path.join(backupSrc, "runner", "pi-sessions", "identity.json"), JSON.stringify(identity), { mode: 0o600 });
    await writeFile(path.join(backupSrc, "runner", "runner-state.json"), JSON.stringify({ runId: f.runId, lifecycle: "suspended" }), { mode: 0o600 });
    const manifest = JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, directories: ["runner"] });
    await writeFile(path.join(backupSrc, "manifest.json"), manifest, { mode: 0o600 });
    await chmod(path.join(backupSrc, "runner", "pi-sessions"), 0o500);

    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const storage = createStorageService(createLocalDiskStorageProvider(path.join(runtimeRoot, `slice3-s4-objects-${randomUUID()}`)));
    await persistNativeHarnessBackup({ db: f.db, storage, owner, scopeDigest, root: backupSrc });
    const [row] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));

    // Flip R from 'current' -> 'superseded' (RED-5 proved restoreDurableNativeHarnessBackup returns false here).
    await f.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.id, row!.id));
    const regularTarget = path.join(runtimeRoot, randomUUID());
    tempDirs.push(regularTarget);
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId, scopeDigest, backupRoot: regularTarget })).toBe(false);

    // GREEN: restorePinnedNativeHarnessBackup restores exact superseded R into private targetDir without changing DB status!
    const pinnedTarget = path.join(runtimeRoot, randomUUID());
    tempDirs.push(pinnedTarget);
    expect(await restorePinnedNativeHarnessBackup({
      db: f.db,
      storage,
      companyId,
      issueId: f.issueId,
      runId: f.runId,
      backupId: row!.id,
      scopeDigest,
      manifestSha256: row!.manifestSha256,
      targetDir: pinnedTarget,
    })).toBe(true);
    expect(JSON.parse(await readFile(path.join(pinnedTarget, "runner", "pi-sessions", "identity.json"), "utf8"))).toEqual(identity);
    const [afterRow] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, row!.id));
    expect(afterRow!.status).toBe("superseded");

    // Negative guard: 'pending' or 'retired' rows are NEVER accepted by restorePinnedNativeHarnessBackup!
    await f.db.update(nativeHarnessBackups).set({ status: "pending" }).where(eq(nativeHarnessBackups.id, row!.id));
    const pendingTarget = path.join(runtimeRoot, randomUUID());
    tempDirs.push(pendingTarget);
    expect(await restorePinnedNativeHarnessBackup({
      db: f.db, storage, companyId, issueId: f.issueId, runId: f.runId,
      backupId: row!.id, scopeDigest, manifestSha256: row!.manifestSha256, targetDir: pendingTarget,
    })).toBe(false);
  }, 60_000);

  it("K1, K3, K4, K5, K8 + Slice 4 N2 piHistoryBranchBinding: held-final, unconfirmed consumer, real WS snapshot, and C host binding", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    await db.update(heartbeatRuns)
      .set({ status: "failed", finishedAt: new Date(Date.now() - 500_000) })
      .where(eq(heartbeatRuns.id, f.runId));

    const envId = randomUUID();
    const workspaceId = randomUUID();
    const sessionId = randomUUID();
    const runnerId = randomUUID();
    const piSessionId = randomUUID();
    const runAId = randomUUID();
    const runBId = randomUUID();
    const runCId = randomUUID();
    const runDId = randomUUID();
    const leaseAId = randomUUID();
    const leaseBId = randomUUID();
    const boxA = `bx_idle_${randomUUID().slice(0, 8)}`;
    const boxB = `bx_gone_${randomUUID().slice(0, 8)}`;
    const boxC = `bx_next_${randomUUID().slice(0, 8)}`;
    const remoteRootA = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${leaseAId}`;
    const scopeDigest = createHash("sha256").update(`${companyId}:${issueId}:${sessionId}`).digest("hex");
    const manifestSha256 = `sha256:${"d".repeat(64)}`;
    const now = Date.now();
    const at = (s: number) => new Date(now + s * 1000);

    await db.insert(environments).values({
      id: envId, name: `env-${envId.slice(0, 8)}`, driver: "sandbox", status: "active", config: {},
    });
    await db.insert(executionWorkspaces).values({
      id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace", strategyType: "sandbox",
      name: "k-fixes-ws", cwd: `/workspaces/${workspaceId}`, providerType: "sandbox", providerRef: remoteRootA,
      status: "active", metadata: {},
    });

    await db.insert(heartbeatRuns).values([
      {
        id: runAId, companyId, agentId, status: "succeeded", runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, sessionIdAfter: piSessionId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-300), finishedAt: at(-250),
        runnerProfileJson: {
          sessionCheckpoint: {
            schema: "paperclip.native-session-checkpoint.v1", driverKind: "pi_rpc",
            sessionId: piSessionId, providerSessionId: piSessionId, workingDirectory: remoteRootA,
            identity: { companyId, issueId, agentId, runId: runAId, sessionId },
          },
        },
      },
      {
        id: runBId, companyId, agentId, status: "failed", errorCode: "native_runner_process_exited",
        runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeCommentId: "cmt-b-wake" },
        createdAt: at(-120), finishedAt: at(-60),
        runnerProfileJson: {},
      },
      {
        id: runCId, companyId, agentId, status: "failed", errorCode: "native_session_startup_failed",
        runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-30), finishedAt: at(-20),
        runnerProfileJson: {},
      },
    ]);

    // K5: seed REAL committed final workspace snapshot on runA via workspace_operations + execution_workspace_snapshots!
    const opAId = randomUUID();
    await db.insert(workspaceOperations).values({
      id: opAId, companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runAId, issueId,
      phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: "final", epoch: 1, generation: 1 },
      finishedAt: at(-252),
    });
    const [insertedSnap] = await db.insert(executionWorkspaceSnapshots).values({
      companyId, executionWorkspaceId: workspaceId, sourceOperationId: opAId, sourceRunId: runAId,
      generation: 1, epoch: 1, status: "committed", objectKey: "ws/snap-a.pcws", manifestDigest: "e".repeat(64), byteSize: 1024,
    }).returning({ id: executionWorkspaceSnapshots.id });
    const snapAId = insertedSnap!.id;

    const stampA = {
      schema: "paperclip.native-harness-backup-stamp.v2",
      sessionScopeSha256: scopeDigest, normalizedSessionId: sessionId, runnerInstanceId: runnerId,
      manifestSha256, sourceProviderLeaseId: boxA, authorizedProviderLeaseId: boxA,
      completedAt: at(-250).toISOString(),
    };
    await db.insert(environmentLeases).values([
      // K8: idle warm source boxA (released, NOT destroyed) for A, while B ran on separate destroyed boxB!
      {
        id: leaseAId, companyId, environmentId: envId, issueId, heartbeatRunId: runAId,
        provider: "sandbox", providerLeaseId: boxA, leasePolicy: "reuse_by_environment",
        status: "released", acquiredAt: at(-295), releasedAt: at(-245), cleanupStatus: "success",
        metadata: { agentId, nativeHarnessBackup: stampA },
      },
      {
        id: leaseBId, companyId, environmentId: envId, issueId, heartbeatRunId: runBId,
        provider: "sandbox", providerLeaseId: boxB, leasePolicy: "reuse_by_environment",
        status: "expired", acquiredAt: at(-118), releasedAt: at(-60), cleanupStatus: "success",
        metadata: {
          agentId,
          remoteExecutionTermination: {
            schema: "paperclip.remote-termination.v1",
            companyId, runId: runBId, leaseId: leaseBId,
            provider: "sandbox", providerLeaseId: boxB, state: "destroyed", confirmedAt: at(-65).toISOString(),
          },
        },
      },
    ]);
    await db.insert(nativeHarnessBackups).values({
      companyId, issueId, runId: runAId, scopeDigest, manifestSha256,
      status: "current", reference: { objectKey: "test/m-a.enc" },
    });
    await db.insert(heartbeatRunEvents).values({
      companyId, runId: runBId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", createdAt: at(-110),
    });

    // K4: a held-final item.completed (agentMessage, channel='final', non-blank text) MUST reject proveMidTurnBoxLoss!
    const [heldEvent] = await db.insert(heartbeatRunEvents).values({
      companyId, runId: runBId, agentId, seq: 2, eventType: "item.completed", stream: "system", level: "info",
      payload: { prpEvent: { payload: { kind: "agentMessage", channel: "final", text: "Completed reply" } } },
    }).returning({ id: heartbeatRunEvents.id });
    expect(await proveMidTurnBoxLoss(db, { companyId, issueId, runId: runBId }))
      .toEqual({ proven: false, reason: "run_has_published_answer" });
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.id, heldEvent!.id));

    // M7: seed a queued comment + applied turn.steered event on B before settlement!
    await db.update(heartbeatRuns)
      .set({
        contextSnapshot: {
          issueId,
          conversationSessionGeneration: 0,
          wakeCommentId: "cmt-b-wake",
          queuedCommentIds: ["cmt-b-queued"],
        },
      })
      .where(eq(heartbeatRuns.id, runBId));
    await db.insert(heartbeatRunEvents).values({
      companyId, runId: runBId, agentId, seq: 3, eventType: "turn.steered", stream: "system", level: "info",
      payload: { commentId: "cmt-b-steer" },
    });

    // K1(a) + K5 + M2 + M7: settleUnsettledMidTurnBoxLossForScope settles B, posts person notice on issueComments,
    // collects wake+queued+steer interruptedInputs, and binds A's REAL execution_workspace_snapshots.id!
    const autoSettled = await settleUnsettledMidTurnBoxLossForScope(db, { companyId, issueId, agentId });
    expect(autoSettled?.settled).toBe(true);
    if (!autoSettled?.settled) return;
    expect(autoSettled.disposition.outcome).toMatchObject({
      kind: "exact",
      targetRunId: runAId,
      workspaceSnapshotId: snapAId,
    });
    expect(autoSettled.disposition.personNoticeId).toBeTruthy();
    expect(autoSettled.disposition.interruptedInputs.map(i => `${i.kind}:${i.id}`)).toEqual(
      expect.arrayContaining(["wake:cmt-b-wake", "queued:cmt-b-queued", "steer:cmt-b-steer"]),
    );

    // M2: verify the person notice was ACTUALLY posted on issue_comments (1 row, keyed by B)!
    const commentsAfterSettle = await db
      .select()
      .from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId)));
    expect(commentsAfterSettle).toHaveLength(1);
    expect(commentsAfterSettle[0]!.id).toBe(autoSettled.disposition.personNoticeId);
    expect(commentsAfterSettle[0]!.body).toContain("last completed turn");

    // M1: verify the agent notice ACTUALLY renders into the real wake prompt AND forces full turn framing!
    const renderedPrompt = renderPaperclipWakePrompt({
      reason: "issue_commented",
      issue: { id: issueId, title: "Test" },
      midTurnBoxLossNotice: autoSettled.agentNotice,
    });
    expect(renderedPrompt).toContain("[Server Notice — Machine Lost Mid-Turn]");
    expect(renderedPrompt).toContain("Act on the new input, not the interrupted ones.");
    expect(buildNativeContinuationPrompt({
      wakePayload: {
        reason: "issue_commented",
        midTurnBoxLossNotice: autoSettled.agentNotice,
        executionContinuation: { resumeDelta: { baseRunId: runAId, comments: [] } },
      },
      previousRunId: runAId,
      issue: { title: "Test", description: null },
      previousIssue: { title: "Test", description: null },
    })).toBeNull();

    // K8: reuse-ON idle source boxA authorizes restore when excluded B has its own confirmed destroyed receipt!
    expect(await retiredSourceAuthorizesNativeBackupRestore(db, {
      companyId, currentRunId: runDId, normalizedSessionId: sessionId,
      manifest: { sourceProviderLeaseId: boxA, runnerInstanceId: runnerId, normalizedSessionId: sessionId },
      manifestSha256, targetProviderLeaseId: boxC,
      midTurnLossExcludedRunIds: [runBId],
    })).toBe(true);

    // K3: C consumed the record but FAILED before emitting session.resumed/turn.accepted -> D STILL sees exact(A)!
    await consumeMidTurnBoxLossOnHandoff(db, { companyId, lostRunId: runBId, consumedByRunId: runCId });
    expect((await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runDId,
    })).kind).toBe("exact");
    // Once C emits turn.accepted (confirmed authority), D sees `ordinary`!
    await db.insert(heartbeatRunEvents).values({
      companyId, runId: runCId, agentId, seq: 1, eventType: "turn.accepted", stream: "system", level: "info",
    });
    expect(await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runDId,
    })).toEqual({ kind: "ordinary" });

    // Slice 4 N2: persist agreed piHistoryBranchBinding on C's own row and verify exact schema & full receipt parser!
    const binding = buildPiHistoryBranchBinding({ disposition: autoSettled.disposition, successorRunId: runCId });
    expect(binding).toMatchObject({
      schema: PI_HISTORY_BRANCH_BINDING_SCHEMA,
      companyId, agentId, issueId, successorRunId: runCId, lostRunId: runBId,
      decision: "exact", baseRunId: runAId, normalizedSessionId: sessionId,
      providerSessionId: piSessionId, manifestSha256, settledReceipt: null,
      excludedLostRunIds: [runBId], skippedCompletedRunIds: [],
    });
    await persistPiHistoryBranchBinding(db, binding!);
    // Immutability guard: a second write for the same successor run C cannot overwrite the bound branch record.
    await persistPiHistoryBranchBinding(db, { ...binding!, baseRunId: randomUUID() });
    const [rowC] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runCId));
    expect((rowC!.profile as Record<string, unknown>)[PI_HISTORY_BRANCH_BINDING_KEY]).toEqual(binding);

    // Verify full receipt reference validation (full receipt: { key, sha256, versionId }).
    expect(parsePiHistorySettledReceiptClaim({
      runId: runAId,
      receipt: { key: "p/receipt.json", sha256: "f".repeat(64), versionId: "v1" },
      end: 100,
      throughSha256: "a".repeat(64),
      leafId: "leaf-1",
    }, piSessionId)).toMatchObject({ runId: runAId, receipt: { key: "p/receipt.json", sha256: "f".repeat(64), versionId: "v1" } });
    // Missing receipt.key/sha256 must return null!
    expect(parsePiHistorySettledReceiptClaim({
      runId: runAId, receiptVersionId: "v1", end: 100, throughSha256: "a".repeat(64), leafId: "leaf-1",
    }, piSessionId)).toBeNull();

    // M5: when candidate A is proved unusable (`native_loss_candidate_unusable`), reselection records A
    // in previouslyRejected, advances to `history`, bumps version, and updates the SAME person notice comment in-place!
    const reselected = await reselectMidTurnLossAfterCandidateUnusable(db, {
      companyId, issueId, lostRunId: runBId, failedCandidateRunId: runAId,
      component: "backup_bytes", reason: "corrupt", nextMessageAlreadySaved: true,
    });
    expect(reselected.settled).toBe(true);
    if (!reselected.settled) return;
    expect(reselected.disposition.outcome.kind).toBe("history");
    expect(reselected.disposition.version).toBeGreaterThan(autoSettled.disposition.version);
    expect(reselected.disposition.personNoticeId).toBe(autoSettled.disposition.personNoticeId);
    const commentsAfterReselect = await db
      .select()
      .from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId)));
    expect(commentsAfterReselect).toHaveLength(1);
    expect(commentsAfterReselect[0]!.body).toContain("this task's history");
    expect(commentsAfterReselect[0]!.body).toContain("[steer #cmt-b-st](#comment-cmt-b-steer)");

    // Integrity classification must accept ONLY fixed native_harness_storage_* fail() codes,
    // never free-text words (sha256, not_found, no_such_key, AccessDenied, transient storage errors).
    expect(isHarnessBackupIntegrityError(new Error("native_harness_storage_manifest_mismatch"))).toBe(true);
    expect(isHarnessBackupIntegrityError(new Error("native_harness_storage_key_invalid"))).toBe(true);
    expect(isHarnessBackupIntegrityError(new Error("native_harness_storage_provider_artifacts_mismatch"))).toBe(true);
    expect(isHarnessBackupIntegrityError(new Error("native_harness_storage_size_limit_exceeded"))).toBe(true);
    expect(isHarnessBackupIntegrityError(new Error("native_harness_storage_hash_mismatch"))).toBe(true);
    expect(isHarnessBackupIntegrityError(new Error("NoSuchKey: not_found for sha256:abcd"))).toBe(false);
    expect(isHarnessBackupIntegrityError(new Error("AccessDenied: bucket permission changed"))).toBe(false);
    expect(isHarnessBackupIntegrityError(new Error("ECONNRESET during decrypt stream"))).toBe(false);
  }, 60_000);

  it("candidate-unusable on C is terminal (no same-run retry) and schedules a new successor run C2 with fresh binding for R2", async () => {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    await db.update(heartbeatRuns)
      .set({ status: "failed", finishedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));

    const envId = randomUUID();
    const sessionId = randomUUID();
    const runnerId = randomUUID();
    const piSessionId = randomUUID();
    const runR2Id = randomUUID();
    const runR1Id = randomUUID();
    const runBId = randomUUID();
    const runCId = randomUUID();
    const leaseR2Id = randomUUID();
    const leaseR1Id = randomUUID();
    const leaseBId = randomUUID();
    const boxR2 = `bx_r2_${randomUUID().slice(0, 8)}`;
    const boxR1 = `bx_r1_${randomUUID().slice(0, 8)}`;
    const boxB = `bx_b_${randomUUID().slice(0, 8)}`;
    const remoteRoot = `/home/user/paperclip-workspace/.paperclip-workspaces/${randomUUID()}-1-${leaseR2Id}`;
    const scopeDigest = createHash("sha256").update(`${companyId}:${issueId}:${sessionId}`).digest("hex");
    const manifestR2 = `sha256:${"2".repeat(64)}`;
    const manifestR1 = `sha256:${"1".repeat(64)}`;
    const now = Date.now();
    const at = (s: number) => new Date(now + s * 1000);

    await db.insert(environments).values({
      id: envId, name: `env-${envId.slice(0, 8)}`, driver: "sandbox", status: "active", config: {},
    });
    await db.insert(heartbeatRuns).values([
      {
        id: runR2Id, companyId, agentId, status: "succeeded", runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, sessionIdAfter: piSessionId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-400), finishedAt: at(-350),
        runnerProfileJson: {
          sessionCheckpoint: {
            schema: "paperclip.native-session-checkpoint.v1", driverKind: "pi_rpc",
            sessionId: piSessionId, providerSessionId: piSessionId, workingDirectory: remoteRoot,
            identity: { companyId, issueId, agentId, runId: runR2Id, sessionId },
          },
        },
      },
      {
        id: runR1Id, companyId, agentId, status: "succeeded", runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, sessionIdAfter: piSessionId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        createdAt: at(-300), finishedAt: at(-250),
        runnerProfileJson: {
          sessionCheckpoint: {
            schema: "paperclip.native-session-checkpoint.v1", driverKind: "pi_rpc",
            sessionId: piSessionId, providerSessionId: piSessionId, workingDirectory: remoteRoot,
            identity: { companyId, issueId, agentId, runId: runR1Id, sessionId },
          },
        },
      },
      {
        id: runBId, companyId, agentId, status: "failed", errorCode: "native_runner_process_exited",
        runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeCommentId: "cmt-b" },
        createdAt: at(-120), finishedAt: at(-60),
        runnerProfileJson: {},
      },
      {
        id: runCId, companyId, agentId, status: "failed", errorCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
        runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeCommentId: "cmt-c-saved" },
        createdAt: at(-30), finishedAt: at(-20),
        runnerProfileJson: {},
      },
    ]);

    const makeStamp = (manifestSha256: string, box: string, finishedAt: Date) => ({
      schema: "paperclip.native-harness-backup-stamp.v2",
      sessionScopeSha256: scopeDigest, normalizedSessionId: sessionId, runnerInstanceId: runnerId,
      manifestSha256, sourceProviderLeaseId: box, authorizedProviderLeaseId: box,
      completedAt: finishedAt.toISOString(),
    });
    await db.insert(environmentLeases).values([
      {
        id: leaseR2Id, companyId, environmentId: envId, issueId, heartbeatRunId: runR2Id,
        provider: "sandbox", providerLeaseId: boxR2, leasePolicy: "ephemeral",
        status: "released", acquiredAt: at(-395), releasedAt: at(-345), cleanupStatus: "success",
        metadata: { agentId, nativeHarnessBackup: makeStamp(manifestR2, boxR2, at(-350)) },
      },
      {
        id: leaseR1Id, companyId, environmentId: envId, issueId, heartbeatRunId: runR1Id,
        provider: "sandbox", providerLeaseId: boxR1, leasePolicy: "ephemeral",
        status: "released", acquiredAt: at(-295), releasedAt: at(-245), cleanupStatus: "success",
        metadata: { agentId, nativeHarnessBackup: makeStamp(manifestR1, boxR1, at(-250)) },
      },
      {
        id: leaseBId, companyId, environmentId: envId, issueId, heartbeatRunId: runBId,
        provider: "sandbox", providerLeaseId: boxB, leasePolicy: "ephemeral",
        status: "expired", acquiredAt: at(-118), releasedAt: at(-60), cleanupStatus: "success",
        metadata: {
          agentId,
          remoteExecutionTermination: {
            schema: "paperclip.remote-termination.v1",
            companyId, runId: runBId, leaseId: leaseBId,
            provider: "sandbox", providerLeaseId: boxB, state: "destroyed", confirmedAt: at(-65).toISOString(),
          },
        },
      },
    ]);
    await db.insert(nativeHarnessBackups).values([
      {
        companyId, issueId, runId: runR2Id, scopeDigest, manifestSha256: manifestR2,
        status: "superseded", reference: { objectKey: "test/m-r2.enc" },
      },
      {
        companyId, issueId, runId: runR1Id, scopeDigest, manifestSha256: manifestR1,
        status: "current", reference: { objectKey: "test/m-r1.enc" },
      },
    ]);
    await db.insert(heartbeatRunEvents).values({
      companyId, runId: runBId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", createdAt: at(-110),
    });

    // 1. Initial settlement elects exact(R1), and C writes its immutable branch binding for base R1.
    const initial = await settleMidTurnBoxLoss(db, { companyId, issueId, lostRunId: runBId });
    expect(initial.settled).toBe(true);
    if (!initial.settled) return;
    expect(initial.disposition.outcome).toMatchObject({ kind: "exact", targetRunId: runR1Id });
    const bindingC = buildPiHistoryBranchBinding({ disposition: initial.disposition, successorRunId: runCId });
    await persistPiHistoryBranchBinding(db, bindingC!);

    // 2. NativeLossCandidateUnusableError MUST be classified as non-retryable terminal on C (no same-run retry),
    //    AND its default recovery projection stays board-blocking so if no C2 is materialized (e.g. reselect fails
    //    or retry cap hit), the failure tx falls through to a visible board block (zero silent stall).
    const err = new NativeLossCandidateUnusableError(runR1Id, "backup_bytes", "durable_backup_integrity_failed");
    const sourceCode = nativeSessionFailureSourceCode(err);
    expect(sourceCode).toBe(NATIVE_LOSS_CANDIDATE_UNUSABLE);
    const disp = nativeSessionFailureDisposition(1, new Date(now), sourceCode);
    expect(disp).toEqual({
      phase: "terminal_failure",
      failureCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      nextAttemptAt: null,
    });
    expect(nativeSessionRecoveryProjection({
      phase: disp.phase,
      failureCode: disp.failureCode,
      agentId,
    })).toMatchObject({
      exhausted: true,
      issueStatus: "blocked",
      recoveryOwner: { kind: "board" },
      recoveryActionOwnerType: "board",
      recoveryActionOwnerAgentId: null,
    });

    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));

    // 3. Atomic savepoint helper inside C's failure tx advances exact(R1) -> rewind(R2) AND materializes C2.
    const scheduled = await db.transaction(async (tx) =>
      attemptMidTurnReselectSuccessorInTx(tx as unknown as typeof db, {
        companyId, issueId, agentId, failedRunId: runCId, lostRunId: runBId,
        failedCandidateRunId: runR1Id, component: "backup_bytes", reason: "corrupt",
      }),
    );
    expect(scheduled).not.toBeNull();
    expect(scheduled!.alreadyScheduled).toBe(false);
    const runC2Id = scheduled!.successorRunId;
    expect(runC2Id).not.toBe(runCId);

    // Idempotent on replay: second call returns the same C2 without creating a duplicate row.
    expect(await materializeMidTurnReselectedSuccessorRun(db, {
      companyId, issueId, agentId, failedRunId: runCId, lostRunId: runBId,
    })).toEqual({ successorRunId: runC2Id, alreadyScheduled: true });

    // 4. Verify the issue stayed in_progress (executor skips block + recovery action upsert when C2 exists),
    //    C2's wakeup is queued for dispatch, C2 preserves the saved input without forceFreshSession,
    //    and C2 gets a fresh binding for R2 while C retains its immutable write-once binding for R1!
    const [issueAfter] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
    expect(issueAfter!.status).toBe("in_progress");
    const openBlockers = await db
      .select({ id: issueRecoveryActions.id })
      .from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    expect(openBlockers).toHaveLength(0);

    const [rowC2] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runC2Id));
    expect(rowC2!.status).toBe("scheduled_retry");
    expect(rowC2!.retryOfRunId).toBe(runCId);
    expect((rowC2!.contextSnapshot as Record<string, unknown>).wakeCommentId).toBe("cmt-c-saved");
    expect((rowC2!.contextSnapshot as Record<string, unknown>).forceFreshSession).toBeUndefined();
    const [wakeC2] = await db
      .select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, rowC2!.wakeupRequestId!));
    expect(wakeC2).toEqual({ status: "queued", runId: runC2Id });

    const decisionForC2 = await resolveResumeAfterLoss(db, {
      companyId, issueId, agentId, conversationSessionGeneration: 0, currentRunId: runC2Id,
    });
    expect(decisionForC2.kind).toBe("rewind");
    if (decisionForC2.kind !== "rewind") return;
    const bindingC2 = buildPiHistoryBranchBinding({ disposition: decisionForC2.disposition, successorRunId: runC2Id });
    await persistPiHistoryBranchBinding(db, bindingC2!);

    const [reloadedC] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runCId));
    const [reloadedC2] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runC2Id));
    expect((reloadedC!.profile as Record<string, unknown>)[PI_HISTORY_BRANCH_BINDING_KEY]).toMatchObject({
      successorRunId: runCId,
      decision: "exact",
      baseRunId: runR1Id,
    });
    expect((reloadedC2!.profile as Record<string, unknown>)[PI_HISTORY_BRANCH_BINDING_KEY]).toMatchObject({
      successorRunId: runC2Id,
      decision: "rewind",
      baseRunId: runR2Id,
      skippedCompletedRunIds: [runR1Id],
    });

    // 5. Negative / cap-hit test: when a run has hit the 8-hop reselection cap, attemptMidTurnReselectSuccessorInTx
    //    returns null (creating NO successor run), so the executor falls through to the board-blocking projection
    //    (issueStatus='blocked', recoveryOwner={ kind: 'board' }) instead of silently stalling!
    const runCappedId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runCappedId, companyId, agentId, status: "failed", errorCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
      scheduledRetryReason: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      scheduledRetryAttempt: 8,
      contextSnapshot: {
        issueId,
        conversationSessionGeneration: 0,
        executionRetryAccounting: { version: 1, failureRetries: 8 },
      },
      createdAt: at(-10), finishedAt: at(-5),
      runnerProfileJson: {},
    });
    const capResult = await db.transaction(async (tx) =>
      attemptMidTurnReselectSuccessorInTx(tx as unknown as typeof db, {
        companyId, issueId, agentId, failedRunId: runCappedId, lostRunId: runBId,
        failedCandidateRunId: runR2Id, component: "backup_bytes", reason: "corrupt",
      }),
    );
    expect(capResult).toBeNull();
    const cappedSuccessors = await db
      .select({ id: heartbeatRuns.id })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runCappedId)));
    expect(cappedSuccessors).toHaveLength(0);

    // Also prove reselection failure (unprovable lostRunId -> settled: false) returns null without creating a successor.
    const runUnsettledFailId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runUnsettledFailId, companyId, agentId, status: "failed", errorCode: NATIVE_LOSS_CANDIDATE_UNUSABLE,
      runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      createdAt: at(-8), finishedAt: at(-4),
      runnerProfileJson: {},
    });
    const unprovableResult = await db.transaction(async (tx) =>
      attemptMidTurnReselectSuccessorInTx(tx as unknown as typeof db, {
        companyId, issueId, agentId, failedRunId: runUnsettledFailId, lostRunId: randomUUID(),
        failedCandidateRunId: runR2Id, component: "backup_bytes", reason: "corrupt",
      }),
    );
    expect(unprovableResult).toBeNull();
    const unprovableSuccessors = await db
      .select({ id: heartbeatRuns.id })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runUnsettledFailId)));
    expect(unprovableSuccessors).toHaveLength(0);
  }, 60_000);
});
