import { createHash, randomUUID } from "node:crypto";
import { mkdir, rm } from "node:fs/promises";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import {
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  type Db,
} from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { afterEach, beforeAll, expect, it } from "vitest";
import {
  canonicalNativeRuntimeContextDigest,
  captureLegacyDurablePrpCheckpoint,
  DurablePrpControlPlane,
} from "../../vendor/paperclip-runner/index.js";
import { resolveLocalRuntimeApiUrl } from "../../runtime-api.js";
import { closeHttpListenerForShutdown } from "../../shutdown.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { currentControllerProcess, currentProcessStartedAtMs } from "../controller-process-identity.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import {
  executePaperclipNativeSession,
  NativeControllerDetachedForRestartError,
  scopedRunnerdStateRoot,
} from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { prepareNativeWorkspaceSync } from "./native-workspace-sync.js";
import {
  describeEmbeddedPostgres,
  nativeRestartFixture,
  remotePreparedWorkspace,
} from "../../__tests__/helpers/native-restart.js";

/**
 * Fork-only embedded-Postgres regression suite for graceful-drain controller restarts during
 * remote warm follow-up preparation:
 * 1. Composed end-to-end DB proof (BUG 1 -> real SIGTERM drain -> real claimNativeRestartRecoveries
 *    preserving drained run status, claim, phase and history while simulating the old controller's
 *    exit by replacing its PID and boot id): verifies NativeControllerDetachedForRestartError,
 *    restart_suspended, exact coordinator recoveryHistory reason, and predecessorWarmFollowUp: true.
 * 2. Real-PG claim matrix across all 4 positive pre-attach follow-up shapes (including
 *    remote_follow_up_never_attached with restartKind="hard" and no restart_suspended history,
 *    remote_runner_never_received_commands, remote_runner_never_launched, and unclaimed continued
 *    session) plus negative controls (first run and own non-inherited PID), asserting the exact
 *    coordinator recoveryHistory reason and predecessorWarmFollowUp flag on every row.
 */
describeEmbeddedPostgres("native warm graceful-drain pre-attach recovery (fork)", () => {
  const environment = nativeRestartFixture();
  const { seedRun } = environment;
  let runtimeRoot: string;
  let companyId: string;
  let agentId: string;

  beforeAll(() => {
    ({ runtimeRoot, companyId, agentId } = environment.current);
  });

  afterEach(() => {
    resetProcessRunAdmissionForTests();
    setStartupRecoveryPhase("ready");
  });

  async function buildWarmExecution(input: {
    db: Db;
    issueId: string;
    runId: string;
    normalizedSessionId: string;
    cwd: string;
    prompt: string;
    lifecycleMode?: "warm" | "per_turn";
  }) {
    const [issue] = await input.db.select().from(issues).where(eq(issues.id, input.issueId));
    const [contract] = await input.db
      .select()
      .from(completionContracts)
      .where(eq(completionContracts.issueId, input.issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([
      { path: "AGENTS.md", mode: 0o444, content: Buffer.from("Follow warm drain instructions.\n") },
    ]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const built = buildNativeExecutionInput({
      companyId,
      runId: input.runId,
      agentId,
      issue: {
        id: issue!.id,
        identifier: issue!.identifier ?? "WARM-1",
        title: issue!.title,
        description: issue!.description,
        workMode: "standard",
      },
      taskPrompt: input.prompt,
      workspace: { id: input.runId, cwd: input.cwd, repoUrl: null, repoRef: null, branchName: null },
      provider: "codex",
      normalizedSessionId: input.normalizedSessionId,
      completionContract: {
        id: contract!.id,
        sha256: contract!.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
      },
      runtimeContext,
    });
    return {
      ...built,
      session: {
        ...built.session,
        lifecyclePolicy:
          input.lifecycleMode === "per_turn"
            ? { mode: "per_turn" as const, idleTimeoutMs: null }
            : { mode: "warm" as const, idleTimeoutMs: 300_000 },
      },
    };
  }

  async function seedSettledWarmPredecessor(input: {
    label: string;
    inheritedPid?: number;
    inheritedStartedAt?: Date;
    lifecycleMode?: "warm" | "per_turn";
    omitSessionIdAfter?: boolean;
  }) {
    const fixtureA = await seedRun(input.label);
    const { db, issueId, runId: runAId } = fixtureA;
    const normalizedSessionId = fixtureA.native.normalizedSessionId;
    const runnerInstanceId = fixtureA.native.runnerInstanceId;
    const providerSessionId = randomUUID();
    const environmentId = randomUUID();
    const leaseAId = randomUUID();
    const providerLeaseId = `warm-box-${randomUUID().slice(0, 8)}`;
    const localCwd = resolve(runtimeRoot, `local-${runAId.slice(0, 8)}`);
    const remoteCwd = resolve(runtimeRoot, `remote-${runAId.slice(0, 8)}`);
    await mkdir(localCwd, { recursive: true });
    await mkdir(remoteCwd, { recursive: true });

    const execA = await buildWarmExecution({
      db,
      issueId,
      runId: runAId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "Turn A completed and left warm Runner ready.",
      lifecycleMode: input.lifecycleMode,
    });

    const checkpointA = {
      schema: "paperclip.native-session-checkpoint.v1",
      driverKind: "codex_app_server" as const,
      sessionId: providerSessionId,
      providerSessionId,
      workingDirectory: remoteCwd,
      activeTurnId: null,
      pendingRuntimeRequests: [],
      identity: { companyId, issueId, agentId, runId: runAId, sessionId: normalizedSessionId },
    };
    const configDigest = `sha256:${createHash("sha256").update(normalizedSessionId).digest("hex")}`;
    const controllerRecoveryA = createNativeControllerRecovery(
      checkpointA as never,
      { configDigest, processConfigDigest: null },
      { runId: runAId, runnerInstanceId, normalizedSessionId },
    );

    const finishedAt = new Date(Date.now() - 60_000);
    const oldControllerBootId = randomUUID();
    const oldControllerStartedAt = new Date(Date.now() - 180_000);
    const hostHash = (await currentControllerProcess()).hostHash;

    await db.insert(environments).values({
      id: environmentId,
      name: `Warm env ${environmentId.slice(0, 8)}`,
      driver: "sandbox",
    });
    await db.insert(environmentLeases).values({
      id: leaseAId,
      companyId,
      environmentId,
      heartbeatRunId: runAId,
      issueId,
      status: "released",
      releasedAt: finishedAt,
      cleanupStatus: "success",
      provider: "sandbox",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd },
    });
    await db
      .update(heartbeatRuns)
      .set({
        status: "succeeded",
        sessionIdAfter: input.omitSessionIdAfter ? null : providerSessionId,
        processPid: input.inheritedPid ?? null,
        processGroupId: input.inheritedPid ?? null,
        processStartedAt: input.inheritedStartedAt ?? null,
        processHostHash: "remote",
        createdAt: new Date(Date.now() - 120_000),
        finishedAt,
        runnerProfileJson: {
          nativeExecutionInput: execA,
          sessionCheckpoint: checkpointA,
          nativeControllerRecovery: controllerRecoveryA,
          nativeWorkspaceSync: {
            ...remotePreparedWorkspace(),
            workspaceId: runAId,
            leaseId: leaseAId,
            providerLeaseId,
            remoteCwd,
          },
        },
      })
      .where(eq(heartbeatRuns.id, runAId));

    const resultAId = randomUUID();
    await db.insert(nativeRunResults).values({
      id: resultAId,
      companyId,
      issueId,
      runId: runAId,
      completionContractId: execA.completionContract.id,
      serverFingerprint: createHash("sha256").update(runAId).digest("hex"),
      schemaStatus: "valid",
      resultJson: { reportedWorkDisposition: "done", summary: "Turn A done." },
      canonicalSha256: createHash("sha256").update("Turn A done.").digest("hex"),
    });
    await db
      .update(nativeRunFinalizations)
      .set({
        phase: "committed",
        resultId: resultAId,
        leaseOwner: null,
        leaseExpiresAt: null,
        recoveryState: null,
        controllerBootId: oldControllerBootId,
        controllerPid: 2_000_000_001,
        controllerProcessStartedAt: oldControllerStartedAt,
        controllerHostHash: hostHash,
      })
      .where(eq(nativeRunFinalizations.runId, runAId));

    // Genuine settled warm controller journal: completed turn.start + committed run.terminal + no close command.
    const cpScratch = resolve(runtimeRoot, `cp-scratch-${runAId}`);
    await mkdir(cpScratch, { recursive: true });
    const identityA = {
      runId: runAId,
      runnerInstanceId,
      environmentLeaseId: leaseAId,
      normalizedSessionId,
      turnId: `turn-${runAId}`,
      itemId: `item-${runAId}`,
    };
    const cp = new DurablePrpControlPlane({
      stateDirectory: cpScratch,
      expectedRunnerVersion: "1.0.0",
      expectedRunnerDigest: `sha256:${"0".repeat(64)}`,
      identity: identityA,
    });
    cp.queueCommand("turn.start", {});
    const checkpointState = {
      ...cp.store.state,
      commands: cp.store.state.commands.map((c) => ({ ...c, status: "completed" as const })),
    };
    const capturedA = captureLegacyDurablePrpCheckpoint(
      JSON.stringify(checkpointState),
      { runId: runAId, runnerInstanceId, normalizedSessionId },
      { version: "1.0.0", digest: `sha256:${"0".repeat(64)}` },
    );
    await db.transaction(async (tx) => {
      await insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: runAId }, capturedA);
    });

    return {
      db,
      issueId,
      runAId,
      normalizedSessionId,
      runnerInstanceId,
      providerSessionId,
      environmentId,
      leaseAId,
      providerLeaseId,
      localCwd,
      remoteCwd,
      execA,
      checkpointA,
      identityA,
      hostHash,
    };
  }

  async function lastRecoveryHistoryReason(db: Db, runId: string): Promise<string | undefined> {
    const [coord] = await db
      .select({ recoveryHistory: nativeRunFinalizations.recoveryHistory })
      .from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId));
    const history = (coord?.recoveryHistory ?? []) as Array<{ reason?: string; disposition?: string }>;
    return history.at(-1)?.reason;
  }

  it("COMPOSED BUG 1 -> REAL DRAIN -> REAL CLAIM: SIGTERM closes listener before drain, warm follow-up detaches as restart_suspended, and new boot claims bootstrap_incomplete with predecessorWarmFollowUp: true", async () => {
    const pred = await seedSettledWarmPredecessor({ label: "WARM-COMPOSED-DRAIN" });
    const {
      db,
      issueId,
      normalizedSessionId,
      runnerInstanceId,
      providerSessionId,
      environmentId,
      providerLeaseId,
      localCwd,
      remoteCwd,
      checkpointA,
    } = pred;

    const runBId = randomUUID();
    const leaseBId = randomUUID();
    const execB = await buildWarmExecution({
      db,
      issueId,
      runId: runBId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "Warm follow-up cut by graceful SIGTERM during backend setup.",
    });

    await db.insert(heartbeatRuns).values({
      id: runBId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdBefore: providerSessionId,
      sessionIdAfter: null,
      processHostHash: "remote",
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      runnerProfileJson: {
        nativeExecutionInput: execB,
        sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
        nativePreparationFencingVersion: 1,
      },
    });
    await db
      .update(issues)
      .set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId })
      .where(eq(issues.id, issueId));
    const [leaseB] = await db
      .insert(environmentLeases)
      .values({
        id: leaseBId,
        companyId,
        environmentId,
        heartbeatRunId: runBId,
        issueId,
        status: "active",
        provider: "sandbox",
        providerLeaseId,
        leasePolicy: "reuse_by_environment",
        metadata: { remoteCwd },
      })
      .returning();
    await db.insert(nativeRunFinalizations).values({
      runId: runBId,
      companyId,
      issueId,
      phase: "observed",
      attempt: 0,
      controllerGeneration: 0,
    });

    const workspaceSync = await prepareNativeWorkspaceSync({
      db,
      runId: runBId,
      companyId,
      workspaceId: runBId,
      workspaceLocalDir: localCwd,
      lease: leaseB as unknown as EnvironmentLease,
      target: {
        kind: "remote",
        transport: "sandbox",
        environmentId,
        leaseId: leaseBId,
        remoteCwd,
        runner: {
          execute: async () => ({ exitCode: 0, stdout: "", stderr: "", timedOut: false, pid: null, startedAt: new Date() }),
        } as never,
      },
    });
    expect(workspaceSync).not.toBeNull();

    // Remove any local controller root from predecessor so Step 1 tests the listener-closed startup detach directly.
    await rm(scopedRunnerdStateRoot(execB), { recursive: true, force: true });

    const listener = environment.current.server!;
    const address = listener.address();
    if (!address || typeof address === "string") throw new Error("Expected TCP runtime API listener");

    // Step 1: Real closeHttpListenerForShutdown (calling closeProcessRunAdmission() before server.close())
    // triggers LocalRuntimeApiListenerClosedError during backend setup; remote warm run MUST detach cleanly
    // and launch zero remote commands after draining starts.
    let drainingStarted = false;
    let caughtError: unknown;
    try {
      await executePaperclipNativeSession({
        db,
        execution: execB,
        runnerInstanceId,
        useRunnerd: false,
        runnerExecutionTarget: {
          kind: "remote",
          transport: "sandbox",
          environmentId,
          leaseId: leaseBId,
          remoteCwd,
          providerKey: "sandbox",
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
          runner: {
            execute: async () => {
              if (drainingStarted) {
                throw new Error("Drained controller must not launch remote runner work");
              }
              return { exitCode: 1, stdout: "", stderr: "", timedOut: false, pid: null, startedAt: new Date() };
            },
          },
        } as never,
        backend: {
          descriptor: async () => {
            resolveLocalRuntimeApiUrl();
            throw new Error("unreachable");
          },
          openSession: async () => {
            resolveLocalRuntimeApiUrl();
            throw new Error("unreachable");
          },
        } as never,
        onEvent: async (event) => {
          if (event.payload?.span !== "native.coordinator.claim") return;
          drainingStarted = true;
          setStartupRecoveryPhase("draining");
          await closeHttpListenerForShutdown({
            server: listener,
            signal: "SIGTERM",
            timeoutMs: 2_000,
            closeRunAdmission: () => closeProcessRunAdmission(),
            log: { info: () => undefined, error: () => undefined },
          });
        },
      });
    } catch (error) {
      caughtError = error;
    } finally {
      if (!listener.listening) {
        await new Promise<void>((resolveListen) => listener.listen(address.port, "127.0.0.1", resolveListen));
      }
    }

    expect(caughtError).toBeInstanceOf(NativeControllerDetachedForRestartError);

    // Step 2: Run REAL graceful drain on runB and verify all drained DB fields before recovery!
    const drained = await heartbeatService(db).drainRunningRunsForShutdown("SIGTERM", new Date(), [runBId]);
    expect(drained.restartSuspendedRunIds).toContain(runBId);

    const [runAfterDrain] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runBId));
    const [coordAfterDrain] = await db
      .select()
      .from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runBId));
    expect(runAfterDrain!.status).toBe("running");
    expect(runAfterDrain!.errorCode).toBeNull();
    expect(coordAfterDrain!.phase).toBe("observed");
    expect(coordAfterDrain!.recoveryState).toBe("awaiting_runner_reattach");
    expect(coordAfterDrain!.leaseOwner).toBeTruthy();
    expect(coordAfterDrain!.attempt).toBeGreaterThanOrEqual(1);
    expect(coordAfterDrain!.controllerGeneration).toBeGreaterThanOrEqual(1);

    // Step 3: Simulate new controller boot (only mark old controller PID dead; DO NOT touch status,
    // phase, leaseOwner, recoveryState, failureDetail, or recoveryHistory) and run REAL claimNativeRestartRecoveries!
    resetProcessRunAdmissionForTests();
    setStartupRecoveryPhase("ready");
    await db
      .update(nativeRunFinalizations)
      .set({ controllerPid: 2_000_000_001, controllerBootId: randomUUID() })
      .where(eq(nativeRunFinalizations.runId, runBId));

    const claims = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runBId],
      now: new Date(Date.now() + 1_000),
    });
    expect(claims).toHaveLength(1);
    expect(claims[0]).toMatchObject({
      kind: "bootstrap_incomplete",
      runId: runBId,
      predecessorWarmFollowUp: true,
      chargesProviderAttempt: false,
    });
    expect(await lastRecoveryHistoryReason(db, runBId)).toBe("remote_runner_never_launched");
  }, 60_000);

  it.each([
    {
      name: "remote_follow_up_never_attached (hard takeover after listener_unavailable, no restart_suspended history)",
      mode: "remote_follow_up_never_attached" as const,
      expectedReason: "remote_follow_up_never_attached",
      restartKind: "hard" as const,
    },
    {
      name: "remote_runner_never_received_commands (observed with inherited PID)",
      mode: "remote_runner_never_received_commands" as const,
      expectedReason: "remote_runner_never_received_commands",
      restartKind: "hard" as const,
    },
    {
      name: "remote_runner_never_launched (observed without PID)",
      mode: "remote_runner_never_launched" as const,
      expectedReason: "remote_runner_never_launched",
      restartKind: "graceful" as const,
    },
    {
      name: "unclaimed continued session (attempt 0)",
      mode: "unclaimed_continued" as const,
      expectedReason: "remote_execution_never_claimed",
      restartKind: "hard" as const,
    },
  ])(
    "REAL-PG CLAIM MATRIX (positive): $name -> bootstrap_incomplete + predecessorWarmFollowUp: true + exact reason",
    async ({ mode, expectedReason, restartKind }) => {
      const inheritedPid =
        mode === "remote_follow_up_never_attached" || mode === "remote_runner_never_received_commands" ? 4242 : undefined;
      const inheritedStartedAt = inheritedPid ? new Date(Date.now() - 90_000) : undefined;
      const pred = await seedSettledWarmPredecessor({
        label: `WARM-MATRIX-${mode}`,
        inheritedPid,
        inheritedStartedAt,
      });
      const {
        db,
        issueId,
        normalizedSessionId,
        runnerInstanceId,
        providerSessionId,
        environmentId,
        providerLeaseId,
        localCwd,
        remoteCwd,
        checkpointA,
        hostHash,
      } = pred;

      const runBId = randomUUID();
      const leaseBId = randomUUID();
      const execB = await buildWarmExecution({
        db,
        issueId,
        runId: runBId,
        normalizedSessionId,
        cwd: localCwd,
        prompt: `Follow-up ${mode}`,
      });
      const past = new Date(Date.now() - 10_000);
      const isSettledListenerFailure = mode === "remote_follow_up_never_attached";
      const isUnclaimed = mode === "unclaimed_continued";

      await db.insert(heartbeatRuns).values({
        id: runBId,
        companyId,
        agentId,
        status: isSettledListenerFailure ? "failed" : "running",
        runtimeMode: "native",
        driverKind: "codex_app_server",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        sessionIdBefore: providerSessionId,
        sessionIdAfter: null,
        processPid: inheritedPid ?? null,
        processGroupId: inheritedPid ?? null,
        processStartedAt: inheritedStartedAt ?? null,
        processHostHash: "remote",
        errorCode: isSettledListenerFailure ? "local_runtime_api_listener_unavailable" : null,
        finishedAt: isSettledListenerFailure ? past : null,
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        runnerProfileJson: {
          nativeExecutionInput: execB,
          sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
          nativePreparationFencingVersion: 1,
          nativeWorkspaceSync: {
            ...remotePreparedWorkspace(),
            workspaceId: runBId,
            leaseId: leaseBId,
            providerLeaseId,
            remoteCwd,
          },
        },
      });
      await db
        .update(issues)
        .set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId })
        .where(eq(issues.id, issueId));
      await db.insert(environmentLeases).values({
        id: leaseBId,
        companyId,
        environmentId,
        heartbeatRunId: runBId,
        issueId,
        status: "active",
        provider: "sandbox",
        providerLeaseId,
        leasePolicy: "reuse_by_environment",
        metadata: { remoteCwd },
      });
      await db.insert(nativeRunFinalizations).values({
        runId: runBId,
        companyId,
        issueId,
        phase: isSettledListenerFailure ? "retryable_failure" : "observed",
        attempt: isUnclaimed ? 0 : 1,
        controllerGeneration: isUnclaimed ? 0 : 1,
        controllerBootId: isUnclaimed ? null : randomUUID(),
        controllerPid: isUnclaimed ? null : 2_000_000_001,
        controllerProcessStartedAt: isUnclaimed ? null : new Date(Date.now() - 120_000),
        controllerHostHash: isUnclaimed ? null : hostHash,
        leaseOwner: isSettledListenerFailure || isUnclaimed ? null : `${runnerInstanceId}:old-boot`,
        leaseExpiresAt: past,
        nextAttemptAt: isSettledListenerFailure ? past : null,
        failureCode: isSettledListenerFailure ? "local_runtime_api_listener_unavailable" : null,
        failureDetail: isSettledListenerFailure
          ? {
              originalFailureCode: "local_runtime_api_listener_unavailable",
              recoveryMode: "bootstrap_retry",
              providerSessionEstablished: false,
              providerEventsExist: false,
              checkpointExists: true,
              message: "local_runtime_api_listener_unavailable",
            }
          : null,
        recoveryState: "awaiting_runner_reattach",
        // Settled listener failures carry no restart_suspended entry in recoveryHistory.
        recoveryHistory: isSettledListenerFailure
          ? []
          : [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
      });

      const claims = await claimNativeRestartRecoveries({
        db,
        restartKind,
        runIds: [runBId],
        now: new Date(),
      });
      expect(claims).toHaveLength(1);
      expect(claims[0]).toMatchObject({
        kind: "bootstrap_incomplete",
        runId: runBId,
        predecessorWarmFollowUp: true,
      });
      expect(await lastRecoveryHistoryReason(db, runBId)).toBe(expectedReason);
    },
    60_000,
  );

  it("REAL-PG CLAIM MATRIX (negative controls): first run stays undefined; own non-inherited PID does NOT enter bootstrap_incomplete", async () => {
    // Negative 1: First run (no settled predecessor) -> bootstrap_incomplete with predecessorWarmFollowUp === undefined.
    const first = await seedRun("WARM-NEG-FIRST");
    const { db } = first;
    const hostHash = (await currentControllerProcess()).hostHash;
    const env1 = randomUUID();
    const lease1 = randomUUID();
    const box1 = `neg-first-${lease1.slice(0, 8)}`;
    const local1 = resolve(runtimeRoot, `neg-first-local-${first.runId.slice(0, 8)}`);
    const remote1 = resolve(runtimeRoot, `neg-first-remote-${first.runId.slice(0, 8)}`);
    await mkdir(local1, { recursive: true });
    await mkdir(remote1, { recursive: true });
    const exec1 = await buildWarmExecution({
      db,
      issueId: first.issueId,
      runId: first.runId,
      normalizedSessionId: first.native.normalizedSessionId,
      cwd: local1,
      prompt: "First turn cut before launch.",
    });
    const past = new Date(Date.now() - 10_000);
    await db.insert(environments).values({ id: env1, name: `Neg1 ${env1.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({
      id: lease1,
      companyId,
      environmentId: env1,
      heartbeatRunId: first.runId,
      issueId: first.issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId: box1,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd: remote1 },
    });
    await db
      .update(heartbeatRuns)
      .set({
        status: "running",
        sessionIdBefore: null,
        sessionIdAfter: null,
        processHostHash: "remote",
        runnerProfileJson: {
          nativeExecutionInput: exec1,
          nativePreparationFencingVersion: 1,
          nativeWorkspaceSync: { ...remotePreparedWorkspace(), workspaceId: first.runId, leaseId: lease1, providerLeaseId: box1, remoteCwd: remote1 },
        },
      })
      .where(eq(heartbeatRuns.id, first.runId));
    await db
      .update(nativeRunFinalizations)
      .set({
        phase: "observed",
        attempt: 1,
        controllerGeneration: 1,
        controllerBootId: randomUUID(),
        controllerPid: 2_000_000_001,
        controllerProcessStartedAt: new Date(Date.now() - 120_000),
        controllerHostHash: hostHash,
        leaseOwner: `${first.native.runnerInstanceId}:old-boot`,
        leaseExpiresAt: past,
        recoveryState: "awaiting_runner_reattach",
        recoveryHistory: [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
      })
      .where(eq(nativeRunFinalizations.runId, first.runId));

    const firstClaims = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [first.runId], now: new Date() });
    expect(firstClaims).toHaveLength(1);
    expect(firstClaims[0]!.kind).toBe("bootstrap_incomplete");
    if (firstClaims[0]!.kind === "bootstrap_incomplete") {
      expect(firstClaims[0]!.predecessorWarmFollowUp).toBeUndefined();
    }
    expect(await lastRecoveryHistoryReason(db, first.runId)).toBe("remote_runner_never_launched");

    // Negative 2: Follow-up with its OWN non-inherited PID -> reattach_remote_runner (never bootstrap_incomplete).
    const pred = await seedSettledWarmPredecessor({ label: "WARM-NEG-OWN-PID" });
    const runOwnPidId = randomUUID();
    const leaseOwnId = randomUUID();
    const execOwn = await buildWarmExecution({
      db: pred.db,
      issueId: pred.issueId,
      runId: runOwnPidId,
      normalizedSessionId: pred.normalizedSessionId,
      cwd: pred.localCwd,
      prompt: "Follow-up that already recorded its own PID.",
    });
    await pred.db.insert(heartbeatRuns).values({
      id: runOwnPidId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: pred.issueId,
      nativeSessionId: pred.normalizedSessionId,
      runnerInstanceId: pred.runnerInstanceId,
      sessionIdBefore: pred.providerSessionId,
      sessionIdAfter: null,
      processPid: 7777,
      processGroupId: 7777,
      processStartedAt: new Date(Date.now() - 30_000),
      processHostHash: "remote",
      contextSnapshot: { issueId: pred.issueId, conversationSessionGeneration: 0 },
      runnerProfileJson: {
        nativeExecutionInput: execOwn,
        sessionCheckpoint: { ...pred.checkpointA, identity: { ...pred.checkpointA.identity, runId: runOwnPidId } },
        nativePreparationFencingVersion: 1,
        nativeWorkspaceSync: {
          ...remotePreparedWorkspace(),
          workspaceId: runOwnPidId,
          leaseId: leaseOwnId,
          providerLeaseId: pred.providerLeaseId,
          remoteCwd: pred.remoteCwd,
        },
      },
    });
    await pred.db
      .update(issues)
      .set({ status: "in_progress", executionRunId: runOwnPidId, assigneeAgentId: agentId })
      .where(eq(issues.id, pred.issueId));
    await pred.db.insert(environmentLeases).values({
      id: leaseOwnId,
      companyId,
      environmentId: pred.environmentId,
      heartbeatRunId: runOwnPidId,
      issueId: pred.issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId: pred.providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd: pred.remoteCwd },
    });
    await pred.db.insert(nativeRunFinalizations).values({
      runId: runOwnPidId,
      companyId,
      issueId: pred.issueId,
      phase: "observed",
      attempt: 1,
      controllerGeneration: 1,
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 120_000),
      controllerHostHash: pred.hostHash,
      leaseOwner: `${pred.runnerInstanceId}:old-boot`,
      leaseExpiresAt: past,
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
    });

    const ownPidClaims = await claimNativeRestartRecoveries({ db: pred.db, restartKind: "hard", runIds: [runOwnPidId], now: new Date() });
    expect(ownPidClaims).toHaveLength(1);
    expect(ownPidClaims[0]!.kind).toBe("reattach_remote_runner");
  }, 60_000);

  it("OVERLAP LIVE-OWNER WAIT: defers B before claiming while A's warm controller is alive, then claims the same B once A releases", async () => {
    const inheritedPid = 4242;
    const inheritedStartedAt = new Date(Date.now() - 90_000);
    const pred = await seedSettledWarmPredecessor({
      label: "WARM-OVERLAP-LIVE-OWNER",
      inheritedPid,
      inheritedStartedAt,
    });
    const {
      db,
      issueId,
      runAId,
      normalizedSessionId,
      runnerInstanceId,
      providerSessionId,
      environmentId,
      providerLeaseId,
      localCwd,
      remoteCwd,
      checkpointA,
      hostHash,
    } = pred;

    // Make A's idle warm controller provably ALIVE on another boot ID (exact overlap shape).
    const processStartedAtMs = await currentProcessStartedAtMs();
    await db
      .update(nativeRunFinalizations)
      .set({
        controllerBootId: randomUUID(),
        controllerPid: process.pid,
        controllerProcessStartedAt: new Date(processStartedAtMs ?? Date.now() - 30_000),
        controllerHostHash: hostHash,
        updatedAt: new Date(),
      })
      .where(eq(nativeRunFinalizations.runId, runAId));

    // Seed B as a due listener-failure retry (unowned, retryable_failure, nextAttemptAt in the past).
    const runBId = randomUUID();
    const leaseBId = randomUUID();
    const execB = await buildWarmExecution({
      db,
      issueId,
      runId: runBId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "Follow-up B due while A's idle controller is still alive.",
    });
    const past = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({
      id: runBId,
      companyId,
      agentId,
      status: "failed",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdBefore: providerSessionId,
      sessionIdAfter: null,
      processPid: inheritedPid,
      processGroupId: inheritedPid,
      processStartedAt: inheritedStartedAt,
      processHostHash: "remote",
      errorCode: "local_runtime_api_listener_unavailable",
      finishedAt: past,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      runnerProfileJson: {
        nativeExecutionInput: execB,
        sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
        nativePreparationFencingVersion: 1,
        nativeWorkspaceSync: {
          ...remotePreparedWorkspace(),
          workspaceId: runBId,
          leaseId: leaseBId,
          providerLeaseId,
          remoteCwd,
        },
      },
    });
    await db
      .update(issues)
      .set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId })
      .where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({
      id: leaseBId,
      companyId,
      environmentId,
      heartbeatRunId: runBId,
      issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd },
    });
    await db.insert(nativeRunFinalizations).values({
      runId: runBId,
      companyId,
      issueId,
      phase: "retryable_failure",
      attempt: 1,
      controllerGeneration: 1,
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 120_000),
      controllerHostHash: hostHash,
      leaseOwner: null,
      leaseExpiresAt: past,
      nextAttemptAt: past,
      failureCode: "local_runtime_api_listener_unavailable",
      failureDetail: {
        originalFailureCode: "local_runtime_api_listener_unavailable",
        recoveryMode: "bootstrap_retry",
        providerSessionEstablished: false,
        providerEventsExist: false,
        checkpointExists: true,
        message: "local_runtime_api_listener_unavailable",
      },
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [],
    });

    // 1. While A's warm controller is alive, claimNativeRestartRecoveries MUST defer BEFORE claiming B
    //    (no generation bump, no attempt bump, no terminal_failure or blocked).
    const now1 = new Date();
    const deferred = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runBId],
      now: now1,
    });
    expect(deferred).toHaveLength(1);
    expect(deferred[0]).toMatchObject({
      kind: "awaiting_evidence",
      runId: runBId,
      reason: "predecessor_warm_owner_still_alive",
    });
    const retryAt = deferred[0]!.kind === "awaiting_evidence" ? deferred[0]!.retryAt : undefined;
    expect(retryAt).toBeInstanceOf(Date);
    expect(retryAt!.getTime()).toBeGreaterThan(now1.getTime());

    const [coordWhileWaiting] = await db
      .select()
      .from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runBId));
    expect(coordWhileWaiting!.phase).toBe("retryable_failure");
    expect(coordWhileWaiting!.attempt).toBe(1);
    expect(coordWhileWaiting!.controllerGeneration).toBe(1);
    expect(coordWhileWaiting!.leaseOwner).toBeNull();
    expect(coordWhileWaiting!.nextAttemptAt!.getTime()).toBe(retryAt!.getTime());

    // 2. Once A's idle controller exits/releases, claiming the EXACT SAME B succeeds cleanly as
    //    bootstrap_incomplete with predecessorWarmFollowUp: true!
    await db
      .update(nativeRunFinalizations)
      .set({ controllerPid: 2_000_000_001 })
      .where(eq(nativeRunFinalizations.runId, runAId));

    const claimed = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runBId],
      now: new Date(retryAt!.getTime() + 1_000),
    });
    expect(claimed).toHaveLength(1);
    expect(claimed[0]).toMatchObject({
      kind: "bootstrap_incomplete",
      runId: runBId,
      predecessorWarmFollowUp: true,
    });
    expect(await lastRecoveryHistoryReason(db, runBId)).toBe("remote_follow_up_never_attached");
  }, 60_000);

  it.each(["per_turn", "warm"] as const)(
    "NO-WARM REGRESSION GUARD: per_turn predecessor A with alive controller never defers %s follow-up B",
    async (bMode) => {
      const inheritedPid = 4242;
      const inheritedStartedAt = new Date(Date.now() - 90_000);
      const pred = await seedSettledWarmPredecessor({
        label: `PER-TURN-A-TO-${bMode}`,
        inheritedPid,
        inheritedStartedAt,
        lifecycleMode: "per_turn",
      });
      const { db, issueId, runAId, normalizedSessionId, runnerInstanceId, providerSessionId, environmentId, providerLeaseId, localCwd, remoteCwd, checkpointA, hostHash } = pred;

      // A's controller process is STILL ALIVE, but A is per_turn and its lease is already released.
      const processStartedAtMs = await currentProcessStartedAtMs();
      await db
        .update(nativeRunFinalizations)
        .set({
          controllerBootId: randomUUID(),
          controllerPid: process.pid,
          controllerProcessStartedAt: new Date(processStartedAtMs ?? Date.now() - 30_000),
          controllerHostHash: hostHash,
          updatedAt: new Date(),
        })
        .where(eq(nativeRunFinalizations.runId, runAId));

      const runBId = randomUUID();
      const leaseBId = randomUUID();
      const execB = await buildWarmExecution({
        db,
        issueId,
        runId: runBId,
        normalizedSessionId,
        cwd: localCwd,
        prompt: `Follow-up B (${bMode}) after per_turn A.`,
        lifecycleMode: bMode,
      });
      const past = new Date(Date.now() - 10_000);
      await db.insert(heartbeatRuns).values({
        id: runBId,
        companyId,
        agentId,
        status: "running",
        runtimeMode: "native",
        driverKind: "codex_app_server",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        sessionIdBefore: providerSessionId,
        sessionIdAfter: null,
        processPid: inheritedPid,
        processGroupId: inheritedPid,
        processStartedAt: inheritedStartedAt,
        processHostHash: "remote",
        contextSnapshot: { issueId, conversationSessionGeneration: 0 },
        runnerProfileJson: {
          nativeExecutionInput: execB,
          sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
          nativePreparationFencingVersion: 1,
          nativeWorkspaceSync: {
            ...remotePreparedWorkspace(),
            workspaceId: runBId,
            leaseId: leaseBId,
            providerLeaseId,
            remoteCwd,
          },
        },
      });
      await db.update(issues).set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId }).where(eq(issues.id, issueId));
      await db.insert(environmentLeases).values({
        id: leaseBId,
        companyId,
        environmentId,
        heartbeatRunId: runBId,
        issueId,
        status: "active",
        provider: "sandbox",
        providerLeaseId,
        leasePolicy: "ephemeral",
        metadata: { remoteCwd },
      });
      await db.insert(nativeRunFinalizations).values({
        runId: runBId,
        companyId,
        issueId,
        phase: "observed",
        attempt: 1,
        controllerGeneration: 1,
        controllerBootId: randomUUID(),
        controllerPid: 2_000_000_001,
        controllerProcessStartedAt: new Date(Date.now() - 120_000),
        controllerHostHash: hostHash,
        leaseOwner: `${runnerInstanceId}:old-boot`,
        leaseExpiresAt: past,
        recoveryState: "awaiting_runner_reattach",
        recoveryHistory: [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
      });

      // MUST claim immediately (NEVER defer with predecessor_warm_owner_still_alive!).
      const claims = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runBId], now: new Date() });
      expect(claims).toHaveLength(1);
      expect(claims[0]!.kind).toBe("bootstrap_incomplete");
      if (claims[0]!.kind === "bootstrap_incomplete") {
        expect(claims[0]!.predecessorWarmFollowUp).toBe(bMode === "warm" ? true : undefined);
      }
      expect(await lastRecoveryHistoryReason(db, runBId)).toBe("remote_runner_never_received_commands");
    },
    60_000,
  );

  it("OVERLAP LOOKUP PARITY: warm A with sessionIdAfter=null + later dead row after B still defers B while A is alive", async () => {
    const inheritedPid = 4242;
    const inheritedStartedAt = new Date(Date.now() - 90_000);
    const pred = await seedSettledWarmPredecessor({
      label: "WARM-OVERLAP-NULL-AFTER",
      inheritedPid,
      inheritedStartedAt,
      omitSessionIdAfter: true,
    });
    const { db, issueId, runAId, normalizedSessionId, runnerInstanceId, providerSessionId, environmentId, providerLeaseId, localCwd, remoteCwd, checkpointA, hostHash } = pred;

    const processStartedAtMs = await currentProcessStartedAtMs();
    await db
      .update(nativeRunFinalizations)
      .set({
        controllerBootId: randomUUID(),
        controllerPid: process.pid,
        controllerProcessStartedAt: new Date(processStartedAtMs ?? Date.now() - 30_000),
        controllerHostHash: hostHash,
        updatedAt: new Date(),
      })
      .where(eq(nativeRunFinalizations.runId, runAId));

    const runBId = randomUUID();
    const leaseBId = randomUUID();
    const execB = await buildWarmExecution({
      db,
      issueId,
      runId: runBId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "Warm B after warm A whose sessionIdAfter is null.",
    });
    const past = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({
      id: runBId,
      companyId,
      agentId,
      status: "failed",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdBefore: providerSessionId,
      sessionIdAfter: null,
      processPid: inheritedPid,
      processGroupId: inheritedPid,
      processStartedAt: inheritedStartedAt,
      processHostHash: "remote",
      errorCode: "local_runtime_api_listener_unavailable",
      createdAt: new Date(Date.now() - 20_000),
      finishedAt: past,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      runnerProfileJson: {
        nativeExecutionInput: execB,
        sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
        nativePreparationFencingVersion: 1,
        nativeWorkspaceSync: { ...remotePreparedWorkspace(), workspaceId: runBId, leaseId: leaseBId, providerLeaseId, remoteCwd },
      },
    });
    // Also insert a later dead succeeded row created AFTER B to prove lt(createdAt, B.createdAt) prevents shadowing A!
    const laterDeadId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: laterDeadId,
      companyId,
      agentId,
      status: "succeeded",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdAfter: providerSessionId,
      createdAt: new Date(Date.now() - 5_000),
      finishedAt: new Date(Date.now() - 2_000),
      runnerProfileJson: {
        nativeExecutionInput: execB,
        sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: laterDeadId } },
      },
    });
    await db.insert(nativeRunFinalizations).values({
      runId: laterDeadId,
      companyId,
      issueId,
      phase: "committed",
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 120_000),
      controllerHostHash: hostHash,
    });
    await db.update(issues).set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({
      id: leaseBId,
      companyId,
      environmentId,
      heartbeatRunId: runBId,
      issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd },
    });
    await db.insert(nativeRunFinalizations).values({
      runId: runBId,
      companyId,
      issueId,
      phase: "retryable_failure",
      attempt: 1,
      controllerGeneration: 1,
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 120_000),
      controllerHostHash: hostHash,
      leaseOwner: null,
      leaseExpiresAt: past,
      nextAttemptAt: past,
      failureCode: "local_runtime_api_listener_unavailable",
      failureDetail: {
        originalFailureCode: "local_runtime_api_listener_unavailable",
        recoveryMode: "bootstrap_retry",
        providerSessionEstablished: false,
        providerEventsExist: false,
        checkpointExists: true,
        message: "local_runtime_api_listener_unavailable",
      },
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [],
    });

    const deferred = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runBId], now: new Date() });
    expect(deferred).toHaveLength(1);
    expect(deferred[0]).toMatchObject({
      kind: "awaiting_evidence",
      runId: runBId,
      reason: "predecessor_warm_owner_still_alive",
    });
  }, 60_000);

  it("OVERLAP SELF-RESOLVING BOUND: observed warm B waiting for 300s live warm A is NOT killed by 120s boundAwaitingEvidence at +121s and claims once A releases at +127s", async () => {
    const inheritedPid = 4242;
    const inheritedStartedAt = new Date(Date.now() - 90_000);
    const pred = await seedSettledWarmPredecessor({
      label: "WARM-OVERLAP-121S",
      inheritedPid,
      inheritedStartedAt,
    });
    const { db, issueId, runAId, normalizedSessionId, runnerInstanceId, providerSessionId, environmentId, providerLeaseId, localCwd, remoteCwd, checkpointA, hostHash } = pred;

    const processStartedAtMs = await currentProcessStartedAtMs();
    await db
      .update(nativeRunFinalizations)
      .set({
        controllerBootId: randomUUID(),
        controllerPid: process.pid,
        controllerProcessStartedAt: new Date(processStartedAtMs ?? Date.now() - 30_000),
        controllerHostHash: hostHash,
        updatedAt: new Date(),
      })
      .where(eq(nativeRunFinalizations.runId, runAId));

    const runBId = randomUUID();
    const leaseBId = randomUUID();
    const execB = await buildWarmExecution({
      db,
      issueId,
      runId: runBId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "Observed warm B after drain waiting on 300s live warm A.",
    });
    const past = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({
      id: runBId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      driverKind: "codex_app_server",
      nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdBefore: providerSessionId,
      sessionIdAfter: null,
      processPid: inheritedPid,
      processGroupId: inheritedPid,
      processStartedAt: inheritedStartedAt,
      processHostHash: "remote",
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      runnerProfileJson: {
        nativeExecutionInput: execB,
        sessionCheckpoint: { ...checkpointA, identity: { ...checkpointA.identity, runId: runBId } },
        nativePreparationFencingVersion: 1,
        nativeWorkspaceSync: { ...remotePreparedWorkspace(), workspaceId: runBId, leaseId: leaseBId, providerLeaseId, remoteCwd },
      },
    });
    await db.update(issues).set({ status: "in_progress", executionRunId: runBId, assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({
      id: leaseBId,
      companyId,
      environmentId,
      heartbeatRunId: runBId,
      issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd },
    });
    await db.insert(nativeRunFinalizations).values({
      runId: runBId,
      companyId,
      issueId,
      phase: "observed",
      attempt: 1,
      controllerGeneration: 1,
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 120_000),
      controllerHostHash: hostHash,
      leaseOwner: `${runnerInstanceId}:old-boot`,
      leaseExpiresAt: past,
      recoveryState: "awaiting_runner_reattach",
      recoveryHistory: [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
    });

    const t0 = new Date();
    const first = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runBId], now: t0 });
    expect(first).toHaveLength(1);
    expect(first[0]).toMatchObject({ kind: "awaiting_evidence", runId: runBId, reason: "predecessor_warm_owner_still_alive" });

    // At +121s (past generic 120s boundAwaitingEvidence, still inside A's 300s warm idle window):
    // MUST stay awaiting_evidence (NOT blocked restart_evidence_timeout)!
    const at121s = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runBId],
      now: new Date(t0.getTime() + 121_000),
    });
    expect(at121s).toHaveLength(1);
    expect(at121s[0]).toMatchObject({ kind: "awaiting_evidence", runId: runBId, reason: "predecessor_warm_owner_still_alive" });
    const [runAt121s] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runBId));
    expect(runAt121s!.status).toBe("running");

    // Once A releases at +127s, the exact same B claims cleanly as bootstrap_incomplete + predecessorWarmFollowUp: true!
    await db
      .update(nativeRunFinalizations)
      .set({ controllerPid: 2_000_000_001 })
      .where(eq(nativeRunFinalizations.runId, runAId));
    const at127s = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runBId],
      now: new Date(t0.getTime() + 127_000),
    });
    expect(at127s).toHaveLength(1);
    expect(at127s[0]).toMatchObject({
      kind: "bootstrap_incomplete",
      runId: runBId,
      predecessorWarmFollowUp: true,
    });
    expect(await lastRecoveryHistoryReason(db, runBId)).toBe("remote_runner_never_received_commands");
  }, 60_000);
});
