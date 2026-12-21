// A controller restart, real runnerd process loss and the due same-run recovery, with isolated PostgreSQL.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, inArray } from "drizzle-orm";
import { expect, it } from "vitest";
import { codexSemanticToolSpecs, type NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  agentTaskSessions,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import {
  describeEmbeddedPostgres,
  fakeCodexAppServer,
  nativeRestartFixture,
  processAlive,
  realProcessIt,
  stopOwnedProcessGroup,
  waitForCondition,
} from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import {
  canonicalNativeRuntimeContextDigest,
  createNativeSessionBackend,
  createRunnerdCodexTransport,
  defaultCapabilityRunnerdBinary,
  NativeProviderTerminalFailure,
} from "../../vendor/paperclip-runner/index.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { heartbeatService } from "../heartbeat.js";
import { persistHeartbeatRunProcessMetadata } from "../heartbeat/run-lifecycle.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeProviderProcessIdentities, NATIVE_PROVIDER_PROCESS_EVENT_TYPES } from "./native-restart-recovery.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { currentNativeControllerIdentity, type NativeRestartRecoveryClaim } from "./native-restart-recovery.js";
import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";

describeEmbeddedPostgres("native run adopted after a server restart then loses its runner", () => {
  const environment = nativeRestartFixture();

  async function seedOwner(
    db: Awaited<ReturnType<typeof environment.seedRun>>["db"],
    companyId: string,
    issueId: string,
  ) {
    const owner = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active",
      membershipRole: "owner" });
    await db.update(issues).set({ responsibleUserId: owner }).where(eq(issues.id, issueId));
    return owner;
  }

  /** A run whose provider session was established (checkpoint saved) and then failed with the given provider error. */
  async function seedFailedProviderRun(label: string, failure: Error, options: { adopted?: boolean } = {}) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(label, undefined);
    const { db, issueId, runId, native } = fixture;
    await seedOwner(db, companyId, issueId);
    const root = join(runtimeRoot, `${runId}-provider-failure`);
    await mkdir(root, { recursive: true });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issue!.identifier ?? issueId, title: issue!.title, description: null,
        prompt: "Continue the task using its history.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    const checkpoint = {
      sessionId: "control-driver-thread",
      identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
      providerSessionId: "control-provider-session",
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile,
      nativeExecutionInput: execution, sessionCheckpoint: checkpoint } }).where(eq(heartbeatRuns.id, runId));
    let restartRecovery: NativeRestartRecoveryClaim | undefined;
    let leaseOwner: string | undefined;
    if (options.adopted) {
      await persistHeartbeatRunProcessMetadata(db, runId, { pid: process.pid, processGroupId: null,
        startedAt: new Date().toISOString(), targetKind: "local" });
      const [processRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const startedAt = processRun?.processStartedAt?.toISOString();
      if (!processRun?.processPid || !startedAt) throw new Error("Adopted runner process identity unavailable");
      const controller = await currentNativeControllerIdentity();
      leaseOwner = `adopted-run:${runId}:${randomUUID()}`;
      await db.update(nativeRunFinalizations).set({
        phase: "observed",
        attempt: 0,
        leaseOwner,
        leaseExpiresAt: new Date(Date.now() + 20 * 60_000),
        controllerBootId: controller.bootId,
        controllerHostHash: controller.hostHash ?? null,
        controllerPid: controller.pid,
        controllerProcessStartedAt: controller.processStartedAt,
        controllerGeneration: 0,
        recoveryState: "awaiting_runner_reattach",
        failureCode: null,
        failureDetail: null,
        nextAttemptAt: null,
      }).where(eq(nativeRunFinalizations.runId, runId));
      restartRecovery = {
        kind: "reattach_existing_runner",
        runId,
        leaseOwner,
        controllerGeneration: 0,
        providerAttempt: 0,
        restartKind: "hard",
        recoveryRequestId: null,
        process: {
          pid: processRun.processPid,
          processGroupId: processRun.processGroupId,
          startedAt,
        },
      };
    }
    const backend = {
      descriptor: async () => ({ kind: "mock" as const, name: "provider-failure-control", version: "1",
        capabilities: { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true } }),
      openSession: async () => { throw failure; },
      recoverSession: async () => { throw failure; },
    };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
      backend: backend as never,
      ...(restartRecovery && leaseOwner ? { restartRecovery, leaseOwner } : {}) }).catch(() => undefined);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { ...fixture, companyId, execution, checkpoint, run: run!, coordinator: coordinator! };
  }

  for (const failure of ["verified runner exit", "provider failure"] as const) realProcessIt(`adoption: ${failure}`, async () => {
    const { companyId, agentId: runAgentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(`ADOPTED-EXIT-${randomUUID()}`, undefined);
    const { db, issueId, runId, native } = fixture;
    await seedOwner(db, companyId, issueId);
    const root = join(runtimeRoot, `session-${native.normalizedSessionId}`),
      home = join(runtimeRoot, `home-${native.normalizedSessionId}`);
    await mkdir(home, { recursive: true });
    await mkdir(root, { recursive: true });
    // The task points at the conversation this checkpoint sealed.
    await db.insert(agentTaskSessions).values({ companyId, agentId: runAgentId, adapterType: "paperclip_runner",
      taskKey: issueId, sessionParamsJson: { sessionId: native.normalizedSessionId },
      sessionDisplayId: native.normalizedSessionId, lastRunId: runId });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution = buildNativeExecutionInput({ companyId, agentId: runAgentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Complete the saved task.",
      workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile,
      nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", execution.provider.kind) } })
      .where(eq(heartbeatRuns.id, runId));
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] };
    const environmentVars = { CODEX_HOME: home, PATH: process.env.PATH };
    const stateDirectory = scopedRunnerdStateRoot(execution);
    const base = environment.transportOptions(fixture, stateDirectory);
    const firstIdentity = { ...base.prpIdentity, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const report = join(root, "result.json");
    await writeFile(report, JSON.stringify(result));
    // The restored provider reports the old turn interrupted after listing it. Its next turn can finish.
    const command = join(root, "fixture-codex");
    await writeFile(command, `#!/bin/sh
if test -f '${stateDirectory}/fake-codex-state.json'; then
  exec '${fakeCodexAppServer}' "$@" --interrupt-restored-turn-after-history --terminal-result-file '${report}'
fi
exec '${fakeCodexAppServer}' "$@" ${failure === "provider failure" ? "--fail-turn-immediately" : "--linger-after-turn-start"}
`, { mode: 0o700 });
    const firstOptions = {
      ...base,
      prpIdentity: firstIdentity,
      codexCommand: command,
      codexArgs: [...base.codexArgs, "--durable-turn-ids"],
      environment: environmentVars, sourceCodexHome: home, runtimeContext, runnerRuntimeContext: runtimeContext,
    };
    const first = createRunnerdCodexTransport(firstOptions);
    let runnerPid: number | null = null;
    let providerPid: number | null = null;
    const launched: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const continuationTransports: Array<{ runId: string; normalizedSessionId: string | null; resumed: boolean;
      driverSessionId: string | null; providerSessionId: string | null }> = [];
    try {
      // A committed/sealed provider session exists before the restart.
      const started = await first.transport.request("thread/start", { cwd: root, dynamicTools: codexSemanticToolSpecs(),
        baseInstructions: runtimeContext.prompt.text });
      const thread = started.thread as { id: string; sessionId?: string; providerIdentity?: Record<string, unknown> };
      const driverSessionId = String(thread.id);
      const providerSessionId = String(thread.sessionId ?? thread.id);
      runnerPid = first.evidence().runnerPid;
      providerPid = first.evidence().providerPid;
      if (!runnerPid) throw new Error("Real runner PID was not observed");
      const startedAt = await readProcessStartedAt(runnerPid);
      if (!startedAt) throw new Error("Runner start fingerprint unavailable");
      await persistHeartbeatRunProcessMetadata(db, runId, { pid: runnerPid, processGroupId: first.evidence().runnerProcessGroupId,
        startedAt, targetKind: "local" });
      await db.update(heartbeatRuns).set({
        runnerProfileJson: { ...fixture.preparedProfile,
          nativeExecutionInput: execution,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", execution.provider.kind),
          sessionCheckpoint: { sessionId: driverSessionId,
            identity: { companyId, issueId, runId, agentId: runAgentId, sessionId: native.normalizedSessionId },
            providerSessionId, ...(thread.providerIdentity === undefined ? {} : { providerIdentity: thread.providerIdentity }),
            process: { runnerPid, runnerProcessGroupId: first.evidence().runnerProcessGroupId,
              providerPid, providerProcessStartedAt: null, codexPid: providerPid, codexProcessStartedAt: null } } },
      }).where(eq(heartbeatRuns.id, runId));
      await first.detachControllerForRestart();

      let adopted = false;
      const heartbeat = heartbeatService(db, {
        nativeSessionBackendFactory: next => {
          if (!("runtimeContext" in next)) throw new Error("Expected the admitted runtime context");
          const adoptedRun = next.binding.runId === runId && !adopted;
          const ready = (async () => {
            const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.binding.runId));
            const session = next.session.normalizedSessionId!;
            const directory = scopedRunnerdStateRoot(next);
            expect(next.binding.runId).toBe(runId);
            expect(session).toBe(native.normalizedSessionId);
            const recover = adoptedRun && run?.processPid === runnerPid && runnerPid !== null;
            if (recover) adopted = true;
            return createNativeSessionBackend(next, { runnerInstanceId: run!.runnerInstanceId!, environment: environmentVars,
              codexTransportFactory: recovery => {
                if (!adoptedRun) continuationTransports.push({ runId: next.binding.runId,
                  normalizedSessionId: next.session.normalizedSessionId, resumed: Boolean(recovery?.persistedSession),
                  driverSessionId: recovery?.persistedSession?.driverSessionId ?? null,
                  providerSessionId: recovery?.persistedSession?.providerSessionId ?? null });
                const bundle = createRunnerdCodexTransport({
                  runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command,
                  codexArgs: firstOptions.codexArgs, resumeActiveTurnId: recovery?.persistedSession?.activeTurnId ?? null,
                  resumeDynamicTools: [],
                  stateDirectory: directory, environment: environmentVars, sourceCodexHome: home,
                  runtimeContext: next.runtimeContext, runnerRuntimeContext: next.runtimeContext,
                  lifecyclePolicy: next.session.lifecyclePolicy,
                  resumeProviderSession: recovery?.persistedSession,
                  providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
                  ...(recover ? {
                    runnerProcessLauncher: () => { throw new Error("adopted runner must not spawn"); },
                    adoptExistingRunner: { pid: runnerPid!, processGroupId: first.evidence().runnerProcessGroupId,
                      startedAt, isAlive: () => processAlive(runnerPid) },
                  } : {}),
                  prpIdentity: recover ? firstIdentity : {
                    runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: run!.runnerProfileJson?.environmentLeaseId
                      ? String(run!.runnerProfileJson.environmentLeaseId) : `lease-${next.binding.runId}`,
                    normalizedSessionId: session, runId: next.binding.runId,
                    turnId: `turn-${next.binding.runId}`, itemId: `item-${next.binding.runId}` },
                  controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId: next.binding.runId, authority }),
                });
                launched.push(bundle);
                return bundle.transport;
              } });
          })();
          return { descriptor: async () => (await ready).descriptor(), openSession: async input => (await ready).openSession(input),
            recoverSession: async (snapshot, options) => (await ready).recoverSession!(snapshot, options) };
        },
      });
      await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId]);
      await waitForCondition("adopted provider turn starts", async () => {
        if (!adopted) return false;
        const started = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started"))).limit(1);
        return started.length > 0;
      }, 20_000);
      if (failure === "verified runner exit") await stopOwnedProcessGroup(runnerPid, stateDirectory);
      await heartbeat.drainActiveRunExecutions();

      const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));

      if (failure === "provider failure") {
        expect(failedRun?.errorCode).toBe("native_provider_terminal_failed");
        expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_terminal_failed", nextAttemptAt: null });
        expect(continuationTransports).toEqual([]);
        return;
      }
      // The adopted Runner's exit is runner loss, not a provider verdict on the session.
      expect(failedRun?.error).toContain("native_adopted_runner_exited: the verified runner exited while its durable authority was active");
      expect.soft(coordinator?.failureCode).not.toBe("native_provider_terminal_failed");
      expect.soft(coordinator?.phase).toBe("retryable_failure");
      expect.soft(failedRun?.errorCode).toBe("native_runner_process_exited");

      // A retryable loss has an exact owner. Do not create a competing fresh child.
      const continuation = await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
      expect.soft(continuation).toMatchObject({ kind: "exact_recovery_pending" });
      expect(coordinator?.failureDetail).toMatchObject({ recoveryMode: "exact_checkpoint_resume", recoverable: true, checkpointExists: true });
      expect(continuationTransports).toEqual([]);
      // Advance the durable deadline only; the reaper must verify the old writer, release quarantine and claim the run.
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await heartbeat.reapOrphanedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [settled] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const calls = (await readFile(join(stateDirectory, "fake-codex-calls.log"), "utf8")).split("\n");
      const [decision] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(calls.filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].includes(call)))
        .toEqual(["thread/start", "turn/start", "thread/resume", "turn/start", "terminal-result:accepted"]);
      expect(decision?.status).toBe("done");
      expect(settled).toMatchObject({ phase: "committed", leaseOwner: null, nextAttemptAt: null });
      expect.soft(next?.contextSnapshot?.forceFreshSession ?? false).toBe(false);
      expect.soft(next?.nativeSessionId).toBe(native.normalizedSessionId);
      expect.soft(next?.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId });
      expect.soft(continuationTransports).toEqual([{ runId, normalizedSessionId: native.normalizedSessionId, resumed: true, driverSessionId, providerSessionId }]);
      expect(next?.status).toBe("succeeded");
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)))).toHaveLength(0);
    } finally {
      await stopOwnedProcessGroup(runnerPid, stateDirectory).catch(() => undefined);
      for (const bundle of launched) await bundle.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
    }
  }, 120_000);

  it("recovers the same run when the verified adopted Runner exit changes only its human wording and keeps its typed code", async () => {
    const failure = new NativeProviderTerminalFailure(
      "notification_transport_failed", false,
      "Notification transport failed closed: native_adopted_runner_exited: the adopted runner stopped serving this session",
      null,
      "native_adopted_runner_exited",
    );
    const { db, companyId, runId, run, coordinator } = await seedFailedProviderRun(
      `REWORDED-ADOPTED-EXIT-${randomUUID()}`, failure, { adopted: true });
    expect(run.error).toContain("native_adopted_runner_exited");
    expect.soft(coordinator?.failureCode).not.toBe("native_provider_terminal_failed");
    expect(coordinator?.failureCode).toBe("native_session_interrupted");
    expect(coordinator?.phase).toBe("retryable_failure");
    expect(coordinator?.failureDetail).toMatchObject({
      recoveryMode: "exact_checkpoint_resume", recoverable: true, checkpointExists: true });
    expect(run.errorCode).toBe("native_runner_process_exited");
    const continuation = await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
    expect(continuation).toMatchObject({ kind: "exact_recovery_pending" });
  }, 120_000);

  it("keeps the verified adopted Runner exit wording terminal when the error carries no typed transport code", async () => {
    const failure = new NativeProviderTerminalFailure("notification_transport_failed", false,
      "Notification transport failed closed: native_adopted_runner_exited: the verified runner exited while its durable authority was active");
    const { run, coordinator } = await seedFailedProviderRun(
      `UNCODED-ADOPTED-EXIT-${randomUUID()}`, failure, { adopted: true });
    expect(run.errorCode).toBe("native_provider_terminal_failed");
    expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_terminal_failed", nextAttemptAt: null });
  }, 120_000);

  realProcessIt("adoption: verified runner exit with the provider process left running", async () => {
    const { companyId, agentId: runAgentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(`ADOPTED-EXIT-LIVE-PROVIDER-${randomUUID()}`, undefined);
    const { db, issueId, runId, native } = fixture;
    await seedOwner(db, companyId, issueId);
    const root = join(runtimeRoot, `session-${native.normalizedSessionId}`),
      home = join(runtimeRoot, `home-${native.normalizedSessionId}`);
    await mkdir(home, { recursive: true });
    await mkdir(root, { recursive: true });
    await db.insert(agentTaskSessions).values({ companyId, agentId: runAgentId, adapterType: "paperclip_runner",
      taskKey: issueId, sessionParamsJson: { sessionId: native.normalizedSessionId },
      sessionDisplayId: native.normalizedSessionId, lastRunId: runId });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution = buildNativeExecutionInput({ companyId, agentId: runAgentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Complete the saved task.",
      workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile,
      nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", execution.provider.kind) } })
      .where(eq(heartbeatRuns.id, runId));
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] };
    const environmentVars = { CODEX_HOME: home, PATH: process.env.PATH };
    const stateDirectory = scopedRunnerdStateRoot(execution);
    const base = environment.transportOptions(fixture, stateDirectory);
    const firstIdentity = { ...base.prpIdentity, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const report = join(root, "result.json");
    await writeFile(report, JSON.stringify(result));
    // The first provider holds a FIFO open for stdin so it survives the Runner's
    // death instead of exiting on pipe EOF. A resumed provider uses the restored-turn path.
    const command = join(root, "fixture-codex");
    await writeFile(command, `#!/bin/sh
if test -f '${stateDirectory}/fake-codex-state.json'; then
  exec '${fakeCodexAppServer}' "$@" --interrupt-restored-turn-after-history --terminal-result-file '${report}'
fi
fifo='${stateDirectory}/provider-stdin-fifo'
rm -f "$fifo"
mkfifo "$fifo"
exec 3<>"$fifo"
exec 4<&0
cat <&4 > "$fifo" &
exec 4<&-
exec '${fakeCodexAppServer}' "$@" --linger-after-turn-start <&3
`, { mode: 0o700 });
    const firstOptions = {
      ...base,
      prpIdentity: firstIdentity,
      codexCommand: command,
      codexArgs: [...base.codexArgs, "--durable-turn-ids"],
      environment: environmentVars, sourceCodexHome: home, runtimeContext, runnerRuntimeContext: runtimeContext,
    };
    const first = createRunnerdCodexTransport(firstOptions);
    let runnerPid: number | null = null;
    let providerPid: number | null = null;
    const launched: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const continuationTransports: Array<{ runId: string; normalizedSessionId: string | null; resumed: boolean;
      driverSessionId: string | null; providerSessionId: string | null }> = [];
    try {
      const started = await first.transport.request("thread/start", { cwd: root, dynamicTools: codexSemanticToolSpecs(),
        baseInstructions: runtimeContext.prompt.text });
      const thread = started.thread as { id: string; sessionId?: string; providerIdentity?: Record<string, unknown> };
      const driverSessionId = String(thread.id);
      const providerSessionId = String(thread.sessionId ?? thread.id);
      runnerPid = first.evidence().runnerPid;
      providerPid = first.evidence().providerPid;
      if (!runnerPid) throw new Error("Real runner PID was not observed");
      if (!providerPid) throw new Error("Real provider PID was not observed");
      const startedAt = await readProcessStartedAt(runnerPid);
      if (!startedAt) throw new Error("Runner start fingerprint unavailable");
      await persistHeartbeatRunProcessMetadata(db, runId, { pid: runnerPid, processGroupId: first.evidence().runnerProcessGroupId,
        startedAt, targetKind: "local" });
      await db.update(heartbeatRuns).set({
        runnerProfileJson: { ...fixture.preparedProfile,
          nativeExecutionInput: execution,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", execution.provider.kind),
          sessionCheckpoint: { sessionId: driverSessionId,
            identity: { companyId, issueId, runId, agentId: runAgentId, sessionId: native.normalizedSessionId },
            providerSessionId, ...(thread.providerIdentity === undefined ? {} : { providerIdentity: thread.providerIdentity }),
            process: { runnerPid, runnerProcessGroupId: first.evidence().runnerProcessGroupId,
              providerPid, providerProcessStartedAt: null, codexPid: providerPid, codexProcessStartedAt: null } } },
      }).where(eq(heartbeatRuns.id, runId));
      await first.detachControllerForRestart();

      let adopted = false;
      const heartbeat = heartbeatService(db, {
        nativeSessionBackendFactory: next => {
          if (!("runtimeContext" in next)) throw new Error("Expected the admitted runtime context");
          const adoptedRun = next.binding.runId === runId && !adopted;
          const ready = (async () => {
            const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.binding.runId));
            const session = next.session.normalizedSessionId!;
            const directory = scopedRunnerdStateRoot(next);
            expect(next.binding.runId).toBe(runId);
            expect(session).toBe(native.normalizedSessionId);
            const recover = adoptedRun && run?.processPid === runnerPid && runnerPid !== null;
            if (recover) adopted = true;
            return createNativeSessionBackend(next, { runnerInstanceId: run!.runnerInstanceId!, environment: environmentVars,
              codexTransportFactory: recovery => {
                if (!adoptedRun) continuationTransports.push({ runId: next.binding.runId,
                  normalizedSessionId: next.session.normalizedSessionId, resumed: Boolean(recovery?.persistedSession),
                  driverSessionId: recovery?.persistedSession?.driverSessionId ?? null,
                  providerSessionId: recovery?.persistedSession?.providerSessionId ?? null });
                const bundle = createRunnerdCodexTransport({
                  runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command,
                  codexArgs: firstOptions.codexArgs, resumeActiveTurnId: recovery?.persistedSession?.activeTurnId ?? null,
                  resumeDynamicTools: [],
                  stateDirectory: directory, environment: environmentVars, sourceCodexHome: home,
                  runtimeContext: next.runtimeContext, runnerRuntimeContext: next.runtimeContext,
                  lifecyclePolicy: next.session.lifecyclePolicy,
                  resumeProviderSession: recovery?.persistedSession,
                  providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
                  ...(recover ? {
                    runnerProcessLauncher: () => { throw new Error("adopted runner must not spawn"); },
                    adoptExistingRunner: { pid: runnerPid!, processGroupId: first.evidence().runnerProcessGroupId,
                      startedAt, isAlive: () => processAlive(runnerPid) },
                  } : {}),
                  prpIdentity: recover ? firstIdentity : {
                    runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: run!.runnerProfileJson?.environmentLeaseId
                      ? String(run!.runnerProfileJson.environmentLeaseId) : `lease-${next.binding.runId}`,
                    normalizedSessionId: session, runId: next.binding.runId,
                    turnId: `turn-${next.binding.runId}`, itemId: `item-${next.binding.runId}` },
                  controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId: next.binding.runId, authority }),
                });
                launched.push(bundle);
                return bundle.transport;
              } });
          })();
          return { descriptor: async () => (await ready).descriptor(), openSession: async input => (await ready).openSession(input),
            recoverSession: async (snapshot, options) => (await ready).recoverSession!(snapshot, options) };
        },
      });
      await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId]);
      await waitForCondition("adopted provider turn starts", async () => {
        if (!adopted) return false;
        const started = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started"))).limit(1);
        return started.length > 0;
      }, 20_000);
      const callsBeforeRunnerExit = (await readFile(join(stateDirectory, "fake-codex-calls.log"), "utf8")).split("\n").filter(Boolean);
      // Kill ONLY the Runner PID. Its provider runs in its own process group and keeps its stdin
      // open through the FIFO, so it must still be alive after the Runner exits.
      process.kill(runnerPid, "SIGKILL");
      await waitForCondition("runner process exits", () => !processAlive(runnerPid), 10_000);
      const providerAliveAfterRunnerExit = processAlive(providerPid);
      expect(providerAliveAfterRunnerExit).toBe(true);
      expect(callsBeforeRunnerExit).toEqual(expect.arrayContaining(["thread/start", "turn/start"]));
      await heartbeat.drainActiveRunExecutions();

      const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [failedCoordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect.soft(failedRun?.error).toContain("native_adopted_runner_exited: the verified runner exited while its durable authority was active");
      expect.soft(failedCoordinator?.phase).toBe("retryable_failure");
      expect.soft(failedRun?.errorCode).toBe("native_runner_process_exited");
      const failedCheckpoint = (failedRun?.runnerProfileJson as { sessionCheckpoint?: Record<string, unknown> } | null)
        ?.sessionCheckpoint ?? {};
      const providerEvents = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId),
          inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_PROCESS_EVENT_TYPES])));
      const providerIdentities = nativeProviderProcessIdentities(failedCheckpoint, providerEvents);
      expect.soft(providerIdentities.map(identity => identity.pid)).toContain(providerPid!);
      const continuation = await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
      expect.soft(continuation).toMatchObject({ kind: "exact_recovery_pending" });
      expect.soft(continuationTransports).toEqual([]);
      // Advance the durable deadline only; the reaper must verify the old writer before resuming.
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await heartbeat.reapOrphanedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [settled] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const calls = (await readFile(join(stateDirectory, "fake-codex-calls.log"), "utf8")).split("\n")
        .filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].includes(call));
      const [decision] = await db.select().from(issues).where(eq(issues.id, issueId));
      const recoveryHistory = (settled?.recoveryHistory ?? []) as Array<Record<string, unknown>>;
      expect(processAlive(providerPid)).toBe(true);
      expect(continuationTransports).toEqual([]);
      expect(calls).toEqual(["thread/start", "turn/start"]);
      expect(next?.status).toBe("failed");
      expect(next?.errorCode).toBe("native_restart_recovery_blocked");
      expect(settled).toMatchObject({ phase: "terminal_failure",
        failureCode: "native_restart_recovery_blocked", recoveryState: "blocked",
        failureDetail: { reason: "live_provider_process_without_runner_authority" } });
      expect(recoveryHistory.at(-1)).toMatchObject({ disposition: "blocked",
        reason: "live_provider_process_without_runner_authority",
        liveProviderPids: expect.arrayContaining([providerPid]) });
      expect(`${next?.errorCode}:${next?.error}`).not.toContain("native_session_cleanup_quarantined");
      expect(decision?.status).not.toBe("done");
    } finally {
      await stopOwnedProcessGroup(runnerPid, stateDirectory).catch(() => undefined);
      for (const bundle of launched) {
        const launchedProviderPid = bundle.evidence().providerPid;
        if (launchedProviderPid && processAlive(launchedProviderPid)) {
          try { process.kill(-launchedProviderPid, "SIGKILL"); } catch { try { process.kill(launchedProviderPid, "SIGKILL"); } catch {} }
        }
        await bundle.transport.close().catch(() => undefined);
      }
      if (providerPid && processAlive(providerPid)) {
        try { process.kill(-providerPid, "SIGKILL"); } catch { try { process.kill(providerPid, "SIGKILL"); } catch {} }
      }
      await first.transport.close().catch(() => undefined);
    }
  }, 180_000);

  it("keeps the existing native_runner_process_exited runner-loss classification", async () => {
    const failure = new NativeProviderTerminalFailure("notification_transport_failed", false,
      "Notification transport failed closed: native_runner_process_exited: runnerd exited unexpectedly with code 137");
    const { run, coordinator, issueId, db } = await seedFailedProviderRun(`RUNNER-LOSS-${randomUUID()}`, failure);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect({
      runErrorCode: run.errorCode,
      phase: coordinator.phase,
      failureCode: coordinator.failureCode,
      issueStatus: issue?.status,
    }).toEqual({
      runErrorCode: "native_runner_process_exited",
      phase: "retryable_failure",
      failureCode: "native_session_interrupted",
      issueStatus: "in_progress",
    });
  }, 120_000);

  it("does not accept a matching notification without an adopted local Runner claim", async () => {
    const failure = new NativeProviderTerminalFailure("notification_transport_failed", false,
      "Notification transport failed closed: native_adopted_runner_exited: the verified runner exited while its durable authority was active");
    const { run, coordinator } = await seedFailedProviderRun(`NO-ADOPTION-${randomUUID()}`, failure);
    expect(run.errorCode).toBe("native_provider_terminal_failed");
    expect(coordinator).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
  });

  it("does not treat an exit before authentication as a verified adopted exit", async () => {
    const failure = new NativeProviderTerminalFailure("notification_transport_failed", false,
      "Notification transport failed closed: native_adopted_runner_exited: runner exited before PRP authentication");
    const { run, coordinator } = await seedFailedProviderRun(`UNVERIFIED-${randomUUID()}`, failure);
    expect(run.errorCode).toBe("native_provider_terminal_failed");
    expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_terminal_failed", nextAttemptAt: null });
  });

  it("keeps a typed provider failure terminal and starts the next run fresh", async () => {
    const failure = new NativeProviderTerminalFailure("provider_turn_failed", false,
      "Codex reported a failed turn: provider verdict on the session");
    const { companyId, runId, run, coordinator, db } = await seedFailedProviderRun(`PROVIDER-FAILURE-${randomUUID()}`, failure);
    expect({
      runErrorCode: run.errorCode,
      phase: coordinator.phase,
      failureCode: coordinator.failureCode,
    }).toEqual({
      runErrorCode: "native_provider_terminal_failed",
      phase: "terminal_failure",
      failureCode: "native_provider_terminal_failed",
    });
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); },
    });
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const next = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)));
    expect(next).toHaveLength(1);
    expect(next[0]?.contextSnapshot).toMatchObject({ forceFreshSession: true });
    await heartbeat.drainActiveRunExecutions();
  }, 120_000);
});
