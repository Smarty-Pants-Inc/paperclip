import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { mkdir, rm, writeFile } from "node:fs/promises";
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
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import {
  canonicalNativeRuntimeContextDigest,
  captureLegacyDurablePrpCheckpoint,
  DurablePrpControlPlane,
} from "../../vendor/paperclip-runner/index.js";
import { resolveLocalRuntimeApiUrl } from "../../runtime-api.js";
import { closeHttpListenerForShutdown } from "../../shutdown.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { prepareNativeWorkspaceSync } from "./native-workspace-sync.js";
import {
  executePaperclipNativeSession,
  NativeControllerDetachedForRestartError,
  scopedRunnerdStateRoot,
} from "./native-session-executor.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import {
  insertMigratedNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";
import {
  nativeRestartFixture,
  describeEmbeddedPostgres,
  remotePreparedWorkspace,
} from "../../__tests__/helpers/native-restart.js";

/**
 * Fork-only regression suite for graceful-drain controller restart during warm follow-up preparation:
 * 1. Graceful SIGTERM drain closes HTTP admission before draining runs; a remote warm run hitting
 *    LocalRuntimeApiListenerClosedError during backend setup must detach as restart_suspended
 *    (never fail with local_runtime_api_listener_unavailable and spend an attempt).
 * 2. When the new controller claims that pre-attach warm follow-up as bootstrap_incomplete
 *    (via remote_follow_up_never_attached, remote_runner_never_received_commands, or
 *    remote_runner_never_launched), warm-owner recovery must restore the settled predecessor's
 *    projection and run #1761's custodyCopyOverOwedClose + inspectRemoteWarmSessionRecovery to
 *    resume on the SAME native session instead of failing with runner_harness_state_mismatch:
 *    resumed_not_suspended (which falls back to a silent fresh session).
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
      issue: { id: issue!.id, identifier: issue!.identifier ?? "WARM-1", title: issue!.title, description: issue!.description, workMode: "standard" },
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
        lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 300_000 },
      },
    };
  }

  it("BUG 1: remote warm startup hitting closed listener during graceful shutdown detaches for restart_suspended instead of failing", async () => {
    const fixture = await seedRun("WARM-SIGTERM-LISTENER");
    const { db, issueId, runId } = fixture;
    const normalizedSessionId = fixture.native.normalizedSessionId;
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const providerLeaseId = `warm-drain-box-${leaseId.slice(0, 8)}`;
    const sandboxDir = resolve(runtimeRoot, `ws-${runId}`);
    const remoteSandboxDir = resolve(runtimeRoot, `remote-${runId}`);
    await mkdir(sandboxDir, { recursive: true });
    await mkdir(remoteSandboxDir, { recursive: true });

    await db.insert(environments).values({
      id: environmentId,
      name: `Warm drain env ${environmentId.slice(0, 8)}`,
      driver: "sandbox",
    });
    const [lease] = await db
      .insert(environmentLeases)
      .values({
        id: leaseId,
        companyId,
        environmentId,
        heartbeatRunId: runId,
        issueId,
        status: "active",
        provider: "sandbox",
        providerLeaseId,
      })
      .returning();

    const execution = await buildWarmExecution({
      db,
      issueId,
      runId,
      normalizedSessionId,
      cwd: sandboxDir,
      prompt: "Warm follow-up cut by graceful SIGTERM during backend setup.",
    });
    await db
      .update(heartbeatRuns)
      .set({
        runnerProfileJson: {
          nativeExecutionInput: execution,
          nativePreparationFencingVersion: 1,
        },
      })
      .where(eq(heartbeatRuns.id, runId));

    const workspaceSync = await prepareNativeWorkspaceSync({
      db,
      runId,
      companyId,
      workspaceId: runId,
      workspaceLocalDir: sandboxDir,
      lease: lease as unknown as EnvironmentLease,
      target: {
        kind: "remote",
        transport: "sandbox",
        environmentId,
        leaseId,
        remoteCwd: remoteSandboxDir,
        runner: { execute: async () => ({ exitCode: 0, stdout: "", stderr: "", timedOut: false, pid: null, startedAt: new Date() }) } as never,
      },
    });
    expect(workspaceSync).not.toBeNull();

    // Use the fixture's real registered local runtime API listener and close it through
    // closeHttpListenerForShutdown (the exact performShutdown call at server/src/index.ts:2386
    // that calls closeProcessRunAdmission() synchronously before server.close()).
    const listener = environment.current.server!;
    const address = listener.address();
    if (!address || typeof address === "string") throw new Error("Expected TCP runtime API listener");

    let caughtError: unknown;
    try {
      await executePaperclipNativeSession({
        db,
        execution,
        runnerInstanceId: fixture.native.runnerInstanceId,
        useRunnerd: true,
        runnerExecutionTarget: {
          kind: "remote",
          transport: "sandbox",
          environmentId,
          leaseId,
          remoteCwd: remoteSandboxDir,
          providerKey: "sandbox",
          sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
          runner: {
            execute: async () => {
              throw new Error("Drained controller must not launch remote runner work");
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

    // Must detach cleanly as NativeControllerDetachedForRestartError (NOT fail with local_runtime_api_listener_unavailable).
    expect(caughtError).toBeInstanceOf(NativeControllerDetachedForRestartError);

    const drained = await heartbeatService(db).drainRunningRunsForShutdown("SIGTERM", new Date(), [runId]);
    expect(drained.restartSuspendedRunIds).toContain(runId);

    const [runAfter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordAfter] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(runAfter!.status).toBe("running");
    expect(runAfter!.errorCode).toBeNull();
    expect(coordAfter!.phase).toBe("observed");
    expect(coordAfter!.recoveryState).toBe("awaiting_runner_reattach");
  }, 60_000);

  it.each(["remote_follow_up_never_attached", "remote_runner_never_launched"] as const)(
    "BUG 2: bootstrap_incomplete (%s) on a resumed warm box restores settled predecessor and adopts idle ready Runner in same session",
    async (mode) => {
      // Seed settled predecessor Send A (runA) and cut follow-up Send B (runB) sharing one nativeSessionId.
      const fixtureA = await seedRun(`WARM-PREDECESSOR-${mode}`);
      const { db, issueId, runId: runAId } = fixtureA;
      const normalizedSessionId = fixtureA.native.normalizedSessionId;
      const runnerInstanceId = fixtureA.native.runnerInstanceId;
      const providerSessionId = randomUUID();
      const environmentId = randomUUID();
      const leaseAId = randomUUID();
      const leaseBId = randomUUID();
      const providerLeaseId = `warm-box-${randomUUID().slice(0, 8)}`;
      const remoteCwd = resolve(runtimeRoot, `remote-warm-${runAId.slice(0, 8)}`);
      const localCwd = resolve(runtimeRoot, `local-warm-${runAId.slice(0, 8)}`);
      await mkdir(remoteCwd, { recursive: true });
      await mkdir(localCwd, { recursive: true });

      const execA = await buildWarmExecution({
        db,
        issueId,
        runId: runAId,
        normalizedSessionId,
        cwd: localCwd,
        prompt: "Turn A completed and left warm Runner ready.",
      });
      const runBId = randomUUID();
      const execB = await buildWarmExecution({
        db,
        issueId,
        runId: runBId,
        normalizedSessionId,
        cwd: localCwd,
        prompt: "Turn B cut during backend setup before attach.",
      });

      const checkpointA = {
        schema: "paperclip.native-session-checkpoint.v1",
        driverKind: "codex_app_server" as const,
        sessionId: providerSessionId,
        providerSessionId,
        workingDirectory: remoteCwd,
        identity: { companyId, issueId, agentId, runId: runAId, sessionId: normalizedSessionId },
      };
      const controllerRecoveryA = createNativeControllerRecovery(
        checkpointA as never,
        { configDigest: `sha256:${createHash("sha256").update(normalizedSessionId).digest("hex")}`, processConfigDigest: null },
        { runId: runAId, runnerInstanceId, normalizedSessionId },
      );

      // Persist runA as succeeded with settled checkpoint + Postgres controller checkpoint (last turn.start completed, never closed).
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
        releasedAt: new Date(Date.now() - 60_000),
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
          sessionIdAfter: providerSessionId,
          finishedAt: new Date(Date.now() - 60_000),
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
        .set({ phase: "committed", resultId: resultAId, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, runAId));

      // Write runA's canonical Postgres controller checkpoint: last turn.start completed, NO close command (runnerNeverClosedAfterLastTurn === true).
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
      const completedTurnState = {
        ...cp.store.state,
        commands: cp.store.state.commands.map((c) => ({ ...c, status: "completed" as const })),
      };
      const capturedA = captureLegacyDurablePrpCheckpoint(
        JSON.stringify(completedTurnState),
        { runId: runAId, runnerInstanceId, normalizedSessionId },
        { version: "1.0.0", digest: `sha256:${"0".repeat(64)}` },
      );
      await db.transaction(async (tx) => {
        await insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: runAId }, capturedA);
      });

      // Seed cut follow-up runB carrying runA's inherited sessionCheckpoint (no own checkpoint, no provider events).
      const past = new Date(Date.now() - 10_000);
      await db.insert(heartbeatRuns).values({
        id: runBId,
        companyId,
        agentId,
        status: mode === "remote_follow_up_never_attached" ? "failed" : "running",
        runtimeMode: "native",
        driverKind: "codex_app_server",
        nativeIssueId: issueId,
        nativeSessionId: normalizedSessionId,
        runnerInstanceId,
        sessionIdBefore: providerSessionId,
        sessionIdAfter: null,
        processHostHash: "remote",
        errorCode: mode === "remote_follow_up_never_attached" ? "local_runtime_api_listener_unavailable" : null,
        finishedAt: mode === "remote_follow_up_never_attached" ? past : null,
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
      const hostHash = (await currentControllerProcess()).hostHash;
      await db.insert(nativeRunFinalizations).values({
        runId: runBId,
        companyId,
        issueId,
        phase: mode === "remote_follow_up_never_attached" ? "retryable_failure" : "observed",
        attempt: 1,
        controllerGeneration: 1,
        controllerBootId: randomUUID(),
        controllerPid: 2_000_000_001,
        controllerProcessStartedAt: new Date(Date.now() - 120_000),
        controllerHostHash: hostHash,
        leaseOwner: mode === "remote_follow_up_never_attached" ? null : `${runnerInstanceId}:old-boot`,
        leaseExpiresAt: past,
        nextAttemptAt: mode === "remote_follow_up_never_attached" ? past : null,
        failureCode: mode === "remote_follow_up_never_attached" ? "local_runtime_api_listener_unavailable" : null,
        failureDetail:
          mode === "remote_follow_up_never_attached"
            ? {
                originalFailureCode: "local_runtime_api_listener_unavailable",
                recoveryMode: "bootstrap_retry",
                providerSessionEstablished: false,
                providerEventsExist: false,
                checkpointExists: true,
                message: "local_runtime_api_listener_unavailable",
              }
            : null,
        recoveryState: mode === "remote_follow_up_never_attached" ? "awaiting_runner_reattach" : "awaiting_runner_reattach",
        recoveryHistory: [
          {
            at: past.toISOString(),
            restartKind: "graceful",
            disposition: "restart_suspended",
            reason: "SIGTERM",
          },
        ],
      });

      // 1. Run REAL claimNativeRestartRecoveries on the new controller boot!
      //    (Incoming restartKind can be "hard" even after an outgoing graceful SIGTERM.)
      const claims = await claimNativeRestartRecoveries({
        db,
        restartKind: mode === "remote_follow_up_never_attached" ? "hard" : "graceful",
        runIds: [runBId],
        now: new Date(),
      });
      expect(claims).toHaveLength(1);
      const claim = claims[0]!;
      expect(claim.kind).toBe("bootstrap_incomplete");
      if (claim.kind !== "bootstrap_incomplete") return;
      expect(claim).toMatchObject({
        kind: "bootstrap_incomplete",
        runId: runBId,
        predecessorWarmFollowUp: true,
      });

      // 2. Simulate blank ephemeral container disk (remove any local state root before execution!).
      const scopedRoot = scopedRunnerdStateRoot(execB);
      await rm(scopedRoot, { recursive: true, force: true });

      // 3. Verify restoreWarmRunnerdController + canRecoverWarmOwner restore runA's projection and
      //    invoke warm recovery (reading box runner-state.json = 'ready' for runA) instead of
      //    skipping warm recovery and throwing runner_harness_state_mismatch: resumed_not_suspended!
      const boxRunnerStateB64 = Buffer.from(
        JSON.stringify({ ...identityA, lifecycle: "ready", outbox: [], pendingTerminalDelivery: null }),
      ).toString("base64");
      const remoteCommands: string[] = [];
      let execError: unknown;
      try {
        await executePaperclipNativeSession({
          db,
          execution: execB,
          runnerInstanceId,
          useRunnerd: true,
          restartRecovery: claim,
          leaseOwner: claim.leaseOwner,
          runnerExecutionTarget: {
            kind: "remote",
            transport: "sandbox",
            environmentId,
            leaseId: leaseBId,
            remoteCwd,
            providerKey: "sandbox",
            effectiveCapabilities: { runnerWebSocketIngress: true },
            sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
            runner: {
              execute: vi.fn(async (req: { args?: string[] }) => {
                const joined = (req.args ?? []).join(" ");
                remoteCommands.push(joined);
                if (req.args?.[0] === "--build-metadata") {
                  return {
                    exitCode: 0,
                    timedOut: false,
                    stderr: "",
                    stdout: JSON.stringify({
                      schema: "paperclip-runner/runnerd-build-metadata/v1",
                      binaryName: "paperclip-runnerd",
                      packageName: "@paperclipai/paperclip-runner",
                      binaryContractVersion: 2,
                      durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"],
                      prpTransportModes: ["listen_ws"],
                    }),
                  };
                }
                if (req.args?.[0] === "--version") {
                  return { exitCode: 0, timedOut: false, stderr: "", stdout: "codex-cli 0.170.0" };
                }
                if (joined.includes("base64")) {
                  return { exitCode: 0, timedOut: false, stderr: "", stdout: boxRunnerStateB64 };
                }
                // Stop after proving warm recovery inspected runA's box state instead of hitting resumed_not_suspended.
                throw new Error("test_reached_past_warm_owner_recovery");
              }),
              syncIn: vi.fn(async () => undefined),
            },
          } as never,
        });
      } catch (error) {
        execError = error;
      }

      // CRITICAL ASSERTION: must NOT fail with runner_harness_state_mismatch: resumed_not_suspended,
      // and MUST have restored runA's controller projection onto the blank container disk!
      const msg = execError instanceof Error ? execError.message : String(execError ?? "");
      const cpExists = await import("node:fs").then((fs) => fs.existsSync(resolve(scopedRoot, "control-plane", "control-plane-state.json")));
      expect(msg).not.toContain("resumed_not_suspended");
      expect(cpExists).toBe(true);
      expect(remoteCommands.length).toBeGreaterThan(0);
    },
    60_000,
  );

  it("NEGATIVE CONTROL: first-run bootstrap_incomplete (no settled predecessor) does NOT set predecessorWarmFollowUp", async () => {
    const fixture = await seedRun("WARM-FIRST-RUN-NO-PREDECESSOR");
    const { db, issueId, runId } = fixture;
    const normalizedSessionId = fixture.native.normalizedSessionId;
    const runnerInstanceId = fixture.native.runnerInstanceId;
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const providerLeaseId = `first-box-${leaseId.slice(0, 8)}`;
    const localCwd = resolve(runtimeRoot, `first-local-${runId.slice(0, 8)}`);
    const remoteCwd = resolve(runtimeRoot, `first-remote-${runId.slice(0, 8)}`);
    await mkdir(localCwd, { recursive: true });
    await mkdir(remoteCwd, { recursive: true });
    const exec = await buildWarmExecution({
      db,
      issueId,
      runId,
      normalizedSessionId,
      cwd: localCwd,
      prompt: "First turn cut before launch.",
    });
    const past = new Date(Date.now() - 10_000);
    const hostHash = (await currentControllerProcess()).hostHash;
    await db.insert(environments).values({ id: environmentId, name: `First env ${environmentId.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      heartbeatRunId: runId,
      issueId,
      status: "active",
      provider: "sandbox",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
    });
    await db
      .update(heartbeatRuns)
      .set({
        status: "running",
        sessionIdBefore: null,
        sessionIdAfter: null,
        processHostHash: "remote",
        runnerProfileJson: {
          nativeExecutionInput: exec,
          nativePreparationFencingVersion: 1,
          nativeWorkspaceSync: {
            ...remotePreparedWorkspace(),
            workspaceId: runId,
            leaseId,
            providerLeaseId,
            remoteCwd,
          },
        },
      })
      .where(eq(heartbeatRuns.id, runId));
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
        leaseOwner: `${runnerInstanceId}:old-boot`,
        leaseExpiresAt: past,
        recoveryState: "awaiting_runner_reattach",
        recoveryHistory: [{ at: past.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM" }],
      })
      .where(eq(nativeRunFinalizations.runId, runId));

    const claims = await claimNativeRestartRecoveries({
      db,
      restartKind: "hard",
      runIds: [runId],
      now: new Date(),
    });
    expect(claims).toHaveLength(1);
    expect(claims[0]!.kind).toBe("bootstrap_incomplete");
    if (claims[0]!.kind === "bootstrap_incomplete") {
      expect(claims[0]!.predecessorWarmFollowUp).toBeUndefined();
    }
  }, 60_000);
});
