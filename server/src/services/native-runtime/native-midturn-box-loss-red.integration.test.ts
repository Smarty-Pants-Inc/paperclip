import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import {
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  nativeHarnessBackups,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  DurablePrpControlPlane,
  captureLegacyDurablePrpCheckpoint,
} from "../../vendor/paperclip-runner/index.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { createReusableLeaseHandoff } from "../environment-lease-handoff.js";
import { prepareRemoteWorkspace } from "../remote-workspaces.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../remote-workspace-epoch-abandonment.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import {
  findNativeSessionResumeRun,
  nativeToolContractFingerprintForTarget,
  rebindNativeSessionCheckpoint,
} from "./native-session-resume.js";
import { resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import { stoppedFollowerDidNoProviderWork } from "./stopped-follower.js";
import { nativeHarnessBackupCursorConflict } from "./native-session-executor.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import {
  insertMigratedNativeRunnerCheckpoint,
  restoreNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";
import {
  nativeHarnessBackupOwner,
  persistNativeHarnessBackup,
  restoreDurableNativeHarnessBackup,
} from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
import { readNativeSessionResumeRefusal } from "./native-session-resume-refusal.js";

/**
 * Mid-turn sandbox loss recovery regression proofs with positive controls.
 *
 * RED-1 proves the host gate mechanics (control vs
 * admitted-turn RED) without claiming to close live O-a.
 */
describeEmbeddedPostgres("mid-turn box loss RED baseline v2 (stacked on #1745 5a58ca3a)", () => {
  const environment = nativeRestartFixture();
  const tempDirs: string[] = [];

  afterEach(async () => {
    for (const dir of tempDirs.splice(0)) {
      await removeNativeHarnessBackup(dir).catch(() => rm(dir, { recursive: true, force: true }));
    }
    vi.unstubAllEnvs();
  });

  async function seedScenario(options: {
    warmReusedTip?: boolean;
    includeRunBTurnStarted?: boolean;
    runBRefused?: boolean;
  } = {}) {
    const f = await environment.seedRun(randomUUID());
    const { db, issueId } = f;
    const { companyId, agentId } = environment.current;
    const normalizedSessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const piSessionId = randomUUID();
    const environmentId = randomUUID();
    const workspaceId = randomUUID();
    const runAId = randomUUID();
    const runBId = randomUUID();
    const runCId = randomUUID();
    const leaseAId = randomUUID();
    const leaseBId = randomUUID();
    const leaseCId = randomUUID();
    const boxB1 = `bx_lost_${randomUUID().slice(0, 8)}`;
    const boxB3 = `bx_next_${randomUUID().slice(0, 8)}`;
    const remoteBase = "/home/user/paperclip-workspace";
    const remoteRootA = `${remoteBase}/.paperclip-workspaces/${workspaceId}-1-${leaseAId}`;
    const scopeDigest = createHash("sha256").update(`${companyId}:${issueId}:${normalizedSessionId}`).digest("hex");
    const manifestSha256 = `sha256:${"a".repeat(64)}`;
    const now = Date.now();
    const at = (deltaSec: number) => new Date(now + deltaSec * 1000);

    await db.insert(environments).values({
      id: environmentId,
      name: `midturn-red-${environmentId.slice(0, 8)}`,
      driver: "sandbox",
      status: "active",
      config: {},
    });

    const execFor = (runId: string, prompt: string) => buildNativeExecutionInput({
      companyId,
      runId,
      issue: { id: issueId, identifier: "RED-1", title: "Mid-turn RED", description: "Test", workMode: "standard" },
      taskPrompt: prompt,
      agentId,
      workspace: { id: workspaceId, cwd: remoteRootA, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId,
      provider: "pi_rpc",
      completionContract: {
        id: "70000000-0000-4000-8000-000000000007",
        sha256: `sha256:${"a".repeat(64)}`,
        schemaVersion: "paperclip.run-result.v1",
        contract: {
          revision: "1",
          objective: "Mid-turn RED test",
          criteria: [{ id: "objective", requirement: "Answer the current turn" }],
        },
      },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    const execA = execFor(runAId, "Remember codeword MANGO");
    const execC = execFor(runCId, "What is the codeword?");

    const checkpointA = {
      schema: "paperclip.native-session-checkpoint.v1",
      driverKind: "pi_rpc",
      sessionId: piSessionId,
      providerSessionId: piSessionId,
      workingDirectory: remoteRootA,
      identity: { companyId, issueId, agentId, runId: runAId, sessionId: normalizedSessionId },
      cursor: { sourceInstanceId: runnerInstanceId, sourceSeq: 119 },
      semanticResult: { reportedWorkDisposition: "completed", continuation: { kind: "none" } },
    };

    const fingerprint = nativeToolContractFingerprintForTarget("remote", "pi_rpc");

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
        errorCode: options.runBRefused ? NATIVE_CHECKPOINT_RESUME_REFUSED : "native_runner_process_exited",
        runtimeMode: "native",
        driverKind: "pi_rpc",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        createdAt: at(-120),
        startedAt: at(-115),
        finishedAt: at(-60),
        runnerProfileJson: {
          nativeExecutionInput: { ...execA, binding: { ...execA.binding, runId: runBId } },
          nativeToolContractFingerprint: fingerprint,
          sessionCheckpoint: {
            ...checkpointA,
            identity: { ...checkpointA.identity, runId: runBId },
            cursor: options.includeRunBTurnStarted
              ? { sourceInstanceId: runnerInstanceId, sourceSeq: 145 }
              : checkpointA.cursor,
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
        createdAt: at(-10),
        startedAt: at(-5),
        runnerProfileJson: {},
      },
    ]);

    const events: Array<typeof heartbeatRunEvents.$inferInsert> = [
      {
        companyId,
        runId: runAId,
        agentId,
        seq: 1,
        eventType: "turn.started",
        stream: "system",
        level: "info",
        createdAt: at(-290),
      },
    ];
    if (options.includeRunBTurnStarted) {
      events.push({
        companyId,
        runId: runBId,
        agentId,
        seq: 1,
        eventType: "turn.started",
        stream: "system",
        level: "info",
        createdAt: at(-110),
      });
    }
    await db.insert(heartbeatRunEvents).values(events);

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

    // Properly bound termination receipt: cleanupStatus='success', receipt.runId===lease.heartbeatRunId, receipt.leaseId===lease.id.
    const receiptFor = (runId: string, leaseId: string) => ({
      schema: "paperclip.remote-termination.v1",
      companyId,
      runId,
      leaseId,
      provider: "sandbox",
      providerLeaseId: boxB1,
      state: "destroyed",
      confirmedAt: at(-65).toISOString(),
    });

    if (options.warmReusedTip) {
      const acquiredA = at(-295);
      const acquiredB = at(-118);
      const handoff = createReusableLeaseHandoff(
        {
          id: leaseAId,
          companyId,
          environmentId,
          executionWorkspaceId: null,
          issueId,
          heartbeatRunId: runAId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          metadata: { agentId },
          acquiredAt: acquiredA,
        },
        {
          id: leaseBId,
          companyId,
          environmentId,
          executionWorkspaceId: null,
          issueId,
          heartbeatRunId: runBId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          metadata: { agentId },
          acquiredAt: acquiredB,
        },
      );
      await db.insert(environmentLeases).values([
        {
          id: leaseAId,
          companyId,
          environmentId,
          issueId,
          heartbeatRunId: runAId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          leasePolicy: "reuse_by_environment",
          status: "expired",
          acquiredAt: acquiredA,
          releasedAt: acquiredB,
          cleanupStatus: "success",
          metadata: {
            agentId,
            nativeHarnessBackup: stampA,
            reusableLeaseSuccessor: handoff,
          },
        },
        {
          id: leaseBId,
          companyId,
          environmentId,
          issueId,
          heartbeatRunId: runBId,
          provider: "sandbox",
          providerLeaseId: boxB1,
          leasePolicy: "reuse_by_environment",
          status: "expired",
          acquiredAt: acquiredB,
          releasedAt: at(-60),
          cleanupStatus: "success",
          metadata: {
            agentId,
            nativeHarnessBackup: stampA,
            reusableLeasePredecessor: handoff,
            remoteExecutionTermination: receiptFor(runBId, leaseBId),
          },
        },
      ]);
    } else {
      await db.insert(environmentLeases).values({
        id: leaseAId,
        companyId,
        environmentId,
        issueId,
        heartbeatRunId: runAId,
        provider: "sandbox",
        providerLeaseId: boxB1,
        leasePolicy: "reuse_by_environment",
        status: "expired",
        releasedAt: at(-60),
        cleanupStatus: "success",
        metadata: {
          nativeHarnessBackup: stampA,
          remoteExecutionTermination: receiptFor(runAId, leaseAId),
        },
      });
    }

    await db.insert(nativeHarnessBackups).values({
      companyId,
      issueId,
      runId: runAId,
      scopeDigest,
      manifestSha256,
      status: "current",
      reference: { objectKey: "test/m-a.enc" },
    });

    const snapshotId = randomUUID();
    const [workspace] = await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      mode: "isolated_workspace",
      strategyType: "sandbox",
      name: "midturn-ws",
      cwd: `/workspaces/${workspaceId}`,
      providerType: "sandbox",
      providerRef: remoteRootA,
      status: "active",
      metadata: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1",
          epoch: 1,
          dirty: true,
          source: { kind: "empty" },
          snapshotId,
          writerRunId: runBId,
          location: {
            environmentId,
            leaseId: options.warmReusedTip ? leaseBId : leaseAId,
            providerLeaseId: boxB1,
            remoteCwd: remoteRootA,
          },
        },
      },
    }).returning();

    return {
      db,
      companyId,
      agentId,
      issueId,
      environmentId,
      workspaceId,
      workspace: workspace!,
      snapshotId,
      normalizedSessionId,
      runnerInstanceId,
      piSessionId,
      runAId,
      runBId,
      runCId,
      leaseAId,
      leaseBId,
      leaseCId,
      boxB1,
      boxB3,
      remoteBase,
      remoteRootA,
      scopeDigest,
      manifestSha256,
      execC,
      at,
    };
  }

  it("RED-1 (Gates 4, 7, 9 + refusal fence): control without turn.started vs RED with turn.started", async () => {
    // CONTROL: unstarted B (no turn.started) skips B back to A and reports no provider work.
    const ctrl = await seedScenario({ includeRunBTurnStarted: false });
    const ctrlSelected = await findNativeSessionResumeRun(ctrl.db, {
      companyId: ctrl.companyId,
      agentId: ctrl.agentId,
      issueId: ctrl.issueId,
      normalizedSessionId: ctrl.normalizedSessionId,
      currentRunId: ctrl.runCId,
      beforeCreatedAt: ctrl.at(-10),
    });
    expect(ctrlSelected?.id).toBe(ctrl.runAId);

    // RED: adding B's turn.started makes selection stop at B and stoppedFollowerDidNoProviderWork return null (queue forces fresh).
    const red = await seedScenario({ includeRunBTurnStarted: true, runBRefused: true });
    const redSelected = await findNativeSessionResumeRun(red.db, {
      companyId: red.companyId,
      agentId: red.agentId,
      issueId: red.issueId,
      normalizedSessionId: red.normalizedSessionId,
      currentRunId: red.runCId,
      beforeCreatedAt: red.at(-10),
    });
    expect(redSelected?.id).toBe(red.runBId);
    expect(await stoppedFollowerDidNoProviderWork(red.db, {
      companyId: red.companyId,
      runId: red.runBId,
    })).toBeNull();

    // #1745 fence opens when B fails with NATIVE_CHECKPOINT_RESUME_REFUSED (proving N1(a)/(b) wiring requirement).
    const refusal = await readNativeSessionResumeRefusal(red.db, red.companyId, red.normalizedSessionId);
    expect(refusal?.runId).toBe(red.runBId);
    expect(refusal?.providerSessionId).toBe(red.piSessionId);
  }, 60_000);

  it("RED-2 (§4.3 / Gate 1, F4 chained): real DB checkpoint restore(B) triggers cursor conflict, while restore(A) control passes", async () => {
    const s = await seedScenario({ includeRunBTurnStarted: true });
    const scratch = await mkdtemp(path.join(os.tmpdir(), "midturn-red2-"));
    tempDirs.push(scratch);

    // Build real DurablePrpCheckpoint snapshots via DurablePrpControlPlane for A (acked=119) and B (acked=145).
    const makeCheckpoint = (runId: string, ackedSourceSeq: number) => {
      const cpDir = path.join(scratch, `cp-${runId}`);
      const cp = new DurablePrpControlPlane({
        stateDirectory: cpDir,
        expectedRunnerVersion: "1.0.0",
        expectedRunnerDigest: `sha256:${"0".repeat(64)}`,
        identity: {
          runId,
          runnerInstanceId: s.runnerInstanceId,
          environmentLeaseId: s.leaseAId,
          normalizedSessionId: s.normalizedSessionId,
          turnId: `turn-${runId}`,
          itemId: `item-${runId}`,
        },
      });
      return captureLegacyDurablePrpCheckpoint(
        JSON.stringify({ ...cp.store.state, ackedSourceSeq }),
        { runId, runnerInstanceId: s.runnerInstanceId, normalizedSessionId: s.normalizedSessionId },
        { version: "1.0.0", digest: `sha256:${"0".repeat(64)}` },
      );
    };

    const checkpointA = makeCheckpoint(s.runAId, 119);
    const checkpointB = makeCheckpoint(s.runBId, 145);
    await s.db.transaction(async tx => {
      await insertMigratedNativeRunnerCheckpoint(tx, { companyId: s.companyId, issueId: s.issueId, runId: s.runAId }, checkpointA);
      await insertMigratedNativeRunnerCheckpoint(tx, { companyId: s.companyId, issueId: s.issueId, runId: s.runBId }, checkpointB);
    });

    // Real controller recovery returns 'unsupported' (B lacks nativeControllerRecovery) -> executor falls back to restoreNativeRunnerCheckpoint(B).
    const recovery = await resolveNativeControllerRecovery(s.db, {
      companyId: s.companyId,
      agentId: s.agentId,
      issueId: s.issueId,
      normalizedSessionId: s.normalizedSessionId,
      currentRunId: s.runCId,
    });
    expect(recovery.kind).toBe("unsupported");

    // Stage M_A backup runner-state.json at nextSourceSeq=120 (produced=119).
    const backupRoot = path.join(scratch, "backup-m-a");
    await mkdir(path.join(backupRoot, "runner"), { recursive: true });
    await writeFile(
      path.join(backupRoot, "runner", "runner-state.json"),
      JSON.stringify({ runnerInstanceId: s.runnerInstanceId, nextSourceSeq: 120 }),
    );

    // CONTROL: real DB restore of A's checkpoint (acked=119) has NO cursor conflict against M_A (produced=119).
    const rootA = path.join(scratch, "restored-a");
    expect(await restoreNativeRunnerCheckpoint(s.db, { companyId: s.companyId, issueId: s.issueId, runId: s.runAId }, rootA, s.normalizedSessionId)).not.toBeNull();
    expect(nativeHarnessBackupCursorConflict({ backupRoot, stateRoot: rootA })).toBeNull();

    // RED: real DB restore of B's checkpoint (acked=145) triggers stale-backup cursor conflict against M_A (produced=119).
    const rootB = path.join(scratch, "restored-b");
    expect(await restoreNativeRunnerCheckpoint(s.db, { companyId: s.companyId, issueId: s.issueId, runId: s.runBId }, rootB, s.normalizedSessionId)).not.toBeNull();
    expect(nativeHarnessBackupCursorConflict({ backupRoot, stateRoot: rootB }))
      .toContain("native_event_replay_conflict: failover backup is behind the controller cursor (backup produced 119, controller acknowledged 145)");
  }, 60_000);

  it("RED-3 (§4.5 / Gate 2, F1 fixed): positive control without B turn.started returns true; adding B turn.started flips to false (plus warm unstamped tip)", async () => {
    // POSITIVE CONTROL: valid hasRemoteTerminationReceipt on destroyed lease A, NO later turn.started -> TRUE!
    const ctrl = await seedScenario({ warmReusedTip: false, includeRunBTurnStarted: false });
    const [leaseA] = await ctrl.db.select().from(environmentLeases).where(eq(environmentLeases.id, ctrl.leaseAId));
    expect(hasRemoteTerminationReceipt(leaseA!)).toBe(true);
    expect(await retiredSourceAuthorizesNativeBackupRestore(ctrl.db, {
      companyId: ctrl.companyId,
      currentRunId: ctrl.runCId,
      normalizedSessionId: ctrl.normalizedSessionId,
      manifest: {
        sourceProviderLeaseId: ctrl.boxB1,
        runnerInstanceId: ctrl.runnerInstanceId,
        normalizedSessionId: ctrl.normalizedSessionId,
      },
      manifestSha256: ctrl.manifestSha256,
      targetProviderLeaseId: ctrl.boxB3,
    })).toBe(true);

    // RED (direct): exact same valid destroyed receipt, ONLY difference is B's turn.started after stamp.completedAt -> FALSE!
    const redDirect = await seedScenario({ warmReusedTip: false, includeRunBTurnStarted: true });
    const [leaseARed] = await redDirect.db.select().from(environmentLeases).where(eq(environmentLeases.id, redDirect.leaseAId));
    expect(hasRemoteTerminationReceipt(leaseARed!)).toBe(true);
    expect(await retiredSourceAuthorizesNativeBackupRestore(redDirect.db, {
      companyId: redDirect.companyId,
      currentRunId: redDirect.runCId,
      normalizedSessionId: redDirect.normalizedSessionId,
      manifest: {
        sourceProviderLeaseId: redDirect.boxB1,
        runnerInstanceId: redDirect.runnerInstanceId,
        normalizedSessionId: redDirect.normalizedSessionId,
      },
      manifestSha256: redDirect.manifestSha256,
      targetProviderLeaseId: redDirect.boxB3,
    })).toBe(false);

    // WARM-REUSED TIP (P3 fixed): environment-runtime.ts:2390-2392 copies stampA onto tip lease B.
    // POSITIVE CONTROL (warm tip, no B turn.started) -> TRUE!
    const ctrlWarm = await seedScenario({ warmReusedTip: true, includeRunBTurnStarted: false });
    const [leaseBWarmCtrl] = await ctrlWarm.db.select().from(environmentLeases).where(eq(environmentLeases.id, ctrlWarm.leaseBId));
    expect(hasRemoteTerminationReceipt(leaseBWarmCtrl!)).toBe(true);
    expect(await retiredSourceAuthorizesNativeBackupRestore(ctrlWarm.db, {
      companyId: ctrlWarm.companyId,
      currentRunId: ctrlWarm.runCId,
      normalizedSessionId: ctrlWarm.normalizedSessionId,
      manifest: {
        sourceProviderLeaseId: ctrlWarm.boxB1,
        runnerInstanceId: ctrlWarm.runnerInstanceId,
        normalizedSessionId: ctrlWarm.normalizedSessionId,
      },
      manifestSha256: ctrlWarm.manifestSha256,
      targetProviderLeaseId: ctrlWarm.boxB3,
    })).toBe(true);

    // RED (warm tip, adding ONLY B's turn.started) -> flips TRUE -> FALSE at :91-101!
    const redWarm = await seedScenario({ warmReusedTip: true, includeRunBTurnStarted: true });
    const [leaseBWarm] = await redWarm.db.select().from(environmentLeases).where(eq(environmentLeases.id, redWarm.leaseBId));
    expect(hasRemoteTerminationReceipt(leaseBWarm!)).toBe(true);
    expect(await retiredSourceAuthorizesNativeBackupRestore(redWarm.db, {
      companyId: redWarm.companyId,
      currentRunId: redWarm.runCId,
      normalizedSessionId: redWarm.normalizedSessionId,
      manifest: {
        sourceProviderLeaseId: redWarm.boxB1,
        runnerInstanceId: redWarm.runnerInstanceId,
        normalizedSessionId: redWarm.normalizedSessionId,
      },
      manifestSha256: redWarm.manifestSha256,
      targetProviderLeaseId: redWarm.boxB3,
    })).toBe(false);
  }, 60_000);

  it("RED-4 (§2 / Gates 3 & 15, F4 chained): dirty workspace blocks C, abandonment drops providerRef -> rebind fails while same-root control succeeds", async () => {
    const s = await seedScenario({ includeRunBTurnStarted: true });
    const [leaseC] = await s.db.insert(environmentLeases).values({
      id: s.leaseCId,
      companyId: s.companyId,
      environmentId: s.environmentId,
      issueId: s.issueId,
      heartbeatRunId: s.runCId,
      provider: "sandbox",
      providerLeaseId: s.boxB3,
      leasePolicy: "reuse_by_environment",
      status: "active",
      metadata: {},
    }).returning();

    const [wsDirty] = await s.db.update(executionWorkspaces)
      .set({
        metadata: {
          remoteWorkspace: {
            ...(s.workspace.metadata!.remoteWorkspace as Record<string, unknown>),
            writerRunId: s.runCId,
          },
        },
      })
      .where(eq(executionWorkspaces.id, s.workspaceId))
      .returning();

    await expect(
      prepareRemoteWorkspace({
        db: s.db,
        workspace: wsDirty!,
        runId: s.runCId,
        lease: leaseC as never,
        target: {
          kind: "remote",
          transport: "sandbox",
          remoteCwd: s.remoteBase,
          providerKey: "sandbox",
          runner: {
            exec: async () => ({ exitCode: 0, stdout: "", stderr: "" }),
            syncIn: async () => undefined,
            syncOut: async () => undefined,
          } as never,
        },
      }),
    ).rejects.toMatchObject({ details: { code: "remote_workspace_prior_allocation_unsaved" } });

    const [runA] = await s.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, s.runAId));

    // POSITIVE CONTROL: preserving A's canonical remoteRoot lets rebindNativeSessionCheckpoint succeed!
    const keptRebound = rebindNativeSessionCheckpoint({
      previousRun: runA!,
      currentExecution: s.execC,
      executionTargetKind: "remote",
      assignedRemoteRoot: s.remoteRootA,
    });
    expect(keptRebound?.providerSessionId).toBe(s.piSessionId);

    // RED: abandonUnverifiedRemoteWorkspaceEpoch clears providerRef=null & increments epoch -> prepareRemoteWorkspace picks new root -> rebind returns null!
    const abandoned = await s.db.transaction(tx =>
      abandonUnverifiedRemoteWorkspaceEpoch(tx, {
        companyId: s.companyId,
        workspaceId: s.workspaceId,
        runId: s.runCId,
        epoch: 1,
        snapshotId: s.snapshotId,
        location: {
          environmentId: s.environmentId,
          leaseId: s.leaseAId,
          providerLeaseId: s.boxB1,
          remoteCwd: s.remoteRootA,
        },
      }),
    );
    expect(abandoned.workspace.providerRef).toBeNull();
    const movedRoot = `${s.remoteBase}/.paperclip-workspaces/${s.workspaceId}-${abandoned.authority.epoch}-${s.leaseCId}`;
    expect(rebindNativeSessionCheckpoint({
      previousRun: runA!,
      currentExecution: s.execC,
      executionTargetKind: "remote",
      assignedRemoteRoot: movedRoot,
    })).toBeNull();
  }, 60_000);

  it("RED-5 (§4.2 S4 historical rewind, F2 fixed): real stored backup restores when current (control=true), fails when superseded (RED=false)", async () => {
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
      companyId,
      issueId: f.issueId,
      runId: f.runId,
      bootId: successor.bootId,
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
    const storage = createStorageService(createLocalDiskStorageProvider(path.join(runtimeRoot, `red5-objects-${randomUUID()}`)));
    await persistNativeHarnessBackup({ db: f.db, storage, owner, scopeDigest, root: backupSrc });

    // POSITIVE CONTROL: with status='current' + real encrypted object in storage -> restore returns TRUE and bytes match!
    const restoreCtrl = path.join(runtimeRoot, randomUUID());
    tempDirs.push(restoreCtrl);
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId, scopeDigest, backupRoot: restoreCtrl })).toBe(true);
    expect(JSON.parse(await readFile(path.join(restoreCtrl, "current", "runner", "pi-sessions", "identity.json"), "utf8"))).toEqual(identity);

    // RED: flip the exact same row from 'current' -> 'superseded' -> restore returns FALSE!
    await f.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    const restoreSuperseded = path.join(runtimeRoot, randomUUID());
    tempDirs.push(restoreSuperseded);
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId, scopeDigest, backupRoot: restoreSuperseded })).toBe(false);
  }, 60_000);
});
