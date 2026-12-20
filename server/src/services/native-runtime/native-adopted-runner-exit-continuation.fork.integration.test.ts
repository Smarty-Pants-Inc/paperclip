// test-budget:allow-standalone-db: a runner adopted after a controller restart, its real exit and the next run need embedded Postgres plus real runnerd/fake-codex processes.
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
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
  completeTerminatedLocalNativeSessionCleanup,
  createNativeSessionBackend,
  createRunnerdCodexTransport,
  defaultCapabilityRunnerdBinary,
  NativeProviderTerminalFailure,
} from "../../vendor/paperclip-runner/index.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { heartbeatService } from "../heartbeat.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";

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
  async function seedFailedProviderRun(label: string, failure: Error) {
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
    const backend = {
      descriptor: async () => ({ kind: "mock" as const, name: "provider-failure-control", version: "1",
        capabilities: { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true } }),
      openSession: async () => { throw failure; },
      recoverSession: async () => { throw failure; },
    };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
      backend: backend as never }).catch(() => undefined);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { ...fixture, companyId, execution, checkpoint, run: run!, coordinator: coordinator! };
  }

  realProcessIt("keeps runner loss distinct from a provider failure and resumes the same conversation", async () => {
    const { companyId, agentId: runAgentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(`ADOPTED-EXIT-${randomUUID()}`, undefined);
    const { db, issueId, runId, native } = fixture;
    await seedOwner(db, companyId, issueId);
    const root = join(runtimeRoot, `session-${native.normalizedSessionId}`),
      home = join(runtimeRoot, `home-${native.normalizedSessionId}`),
      stateDirectory = join(root, "session");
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
    const base = environment.transportOptions(fixture, stateDirectory);
    const firstIdentity = { ...base.prpIdentity, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const firstOptions = {
      ...base,
      prpIdentity: firstIdentity,
      codexArgs: [...base.codexArgs, "--durable-turn-ids", "--linger-after-turn-start"],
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
      const started = await first.transport.request("thread/start", { cwd: root, dynamicTools: [],
        baseInstructions: runtimeContext.prompt.text });
      const thread = started.thread as { id: string; sessionId?: string; providerIdentity?: Record<string, unknown> };
      const driverSessionId = String(thread.id);
      const providerSessionId = String(thread.sessionId ?? thread.id);
      runnerPid = first.evidence().runnerPid;
      providerPid = first.evidence().providerPid;
      if (!runnerPid) throw new Error("Real runner PID was not observed");
      const startedAt = await readProcessStartedAt(runnerPid);
      if (!startedAt) throw new Error("Runner start fingerprint unavailable");
      await db.update(heartbeatRuns).set({
        processPid: runnerPid, processGroupId: first.evidence().runnerProcessGroupId,
        processStartedAt: new Date(startedAt),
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
          const adoptedRun = next.binding.runId === runId;
          const ready = (async () => {
            const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.binding.runId));
            const session = next.session.normalizedSessionId!;
            const directory = adoptedRun ? stateDirectory : join(runtimeRoot, `session-${session}`, "session");
            const nextHome = adoptedRun ? home : join(runtimeRoot, `home-${session}`);
            if (!adoptedRun) await mkdir(nextHome, { recursive: true });
            if (!adoptedRun) await mkdir(directory, { recursive: true });
            if (!adoptedRun) await writeFile(join(directory, "result.json"), JSON.stringify(result));
            const env = adoptedRun ? environmentVars : { CODEX_HOME: nextHome, PATH: process.env.PATH };
            const recover = adoptedRun && run?.processPid === runnerPid && runnerPid !== null;
            if (recover) adopted = true;
            return createNativeSessionBackend(next, { runnerInstanceId: run!.runnerInstanceId!, environment: env,
              codexTransportFactory: recovery => {
                if (!adoptedRun) continuationTransports.push({ runId: next.binding.runId,
                  normalizedSessionId: next.session.normalizedSessionId, resumed: Boolean(recovery?.persistedSession),
                  driverSessionId: recovery?.persistedSession?.driverSessionId ?? null,
                  providerSessionId: recovery?.persistedSession?.providerSessionId ?? null });
                const bundle = createRunnerdCodexTransport({
                  runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
                  codexArgs: recover
                    ? [...base.codexArgs, "--durable-turn-ids", "--linger-after-turn-start"]
                    : ["--state-file", join(directory, "fake-codex-state.json"), "--call-log", join(directory, "fake-codex-calls.log"),
                        "--durable-turn-ids", "--terminal-result-file", join(directory, "result.json")],
                  stateDirectory: directory, environment: env, sourceCodexHome: nextHome,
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
      // The adopted Runner exits mid-turn; its real notification closes the turn
      // with native_adopted_runner_exited: the verified runner exited while its
      // durable authority was active.
      await stopOwnedProcessGroup(runnerPid, stateDirectory);
      await heartbeat.drainActiveRunExecutions();

      const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));

      // 1. The adopted Runner's exit is runner loss, not a provider verdict on the session.
      expect.soft(coordinator?.failureCode).not.toBe("native_provider_terminal_failed");
      expect.soft(coordinator?.phase).toBe("retryable_failure");
      expect.soft(failedRun?.errorCode).toBe("native_runner_process_exited");

      // The killed local Runner is proven dead; settle its in-process close
      // quarantine so the task's next run may be admitted.
      completeTerminatedLocalNativeSessionCleanup({ companyId, runId, runnerInstanceId: fixture.native.runnerInstanceId });

      // The product's own recovery creates the next run.
      const continuation = await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
      expect.soft(continuation).toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const children = await db.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)))
        .orderBy(asc(heartbeatRuns.createdAt));
      const next = children[0];
      expect.soft(next).toBeDefined();
      if (next) {
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
        const [nextAfter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.id));
        const nextTransport = continuationTransports.find(entry => entry.runId === next.id);
        // 2. The next run continues the kept conversation instead of starting a new one.
        expect.soft(nextAfter?.contextSnapshot?.forceFreshSession ?? false).toBe(false);
        const nextCheckpoint = (nextAfter?.runnerProfileJson as { sessionCheckpoint?: { providerSessionId?: unknown } })
          ?.sessionCheckpoint;
        expect.soft({
          nativeSessionId: nextAfter?.nativeSessionId ?? null,
          providerSessionId: nextCheckpoint?.providerSessionId ?? null,
        }).toEqual({ nativeSessionId: native.normalizedSessionId, providerSessionId });
        expect.soft({
          resumed: nextTransport?.resumed ?? false,
          driverSessionId: nextTransport?.driverSessionId ?? null,
          providerSessionId: nextTransport?.providerSessionId ?? null,
        }).toEqual({ resumed: true, driverSessionId, providerSessionId });
      }
    } finally {
      await stopOwnedProcessGroup(runnerPid, stateDirectory).catch(() => undefined);
      for (const bundle of launched) await bundle.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
    }
  }, 120_000);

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

  it("keeps a real provider failure terminal and starts the next run fresh", async () => {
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
