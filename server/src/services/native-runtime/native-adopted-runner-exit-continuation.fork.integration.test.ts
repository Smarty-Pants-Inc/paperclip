// A controller restart, real runnerd process loss and the due same-run recovery, with isolated PostgreSQL.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { codexSemanticToolSpecs, NativeNotificationTransportFailure } from "@paperclipai/paperclip-runner";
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
} from "../../vendor/paperclip-runner/index.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { heartbeatService } from "../heartbeat.js";
import { persistHeartbeatRunProcessMetadata } from "../heartbeat/run-lifecycle.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { scopedRunnerdStateRoot } from "./native-session-executor.js";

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

  const survivor = "verified runner exit with the provider process left running";
  const original = "native_adopted_runner_exited: the verified runner exited while its durable authority was active";
  const reworded = "native_adopted_runner_exited: the adopted runner stopped serving this session";
  const cases = ["verified runner exit", "reworded typed exit", "uncoded original wording", "provider failure", survivor] as const;
  for (const failure of cases) realProcessIt(`adoption: ${failure}`, async () => {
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
${failure === survivor ? `# Keep the provider's input open after its Runner exits.
fifo='${stateDirectory}/provider-stdin-fifo'
mkfifo "$fifo"
exec 3<>"$fifo"
exec 4<&0
cat <&4 > "$fifo" &
exec 4<&-
exec 0<&3` : ""}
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
      let observedExit: { code: string; message: string } | undefined;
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
                if (recover && (failure === "reworded typed exit" || failure === "uncoded original wording")) {
                  // Relay the real monitor's exit after the process dies. Vary just one field
                  // before the notification pump records it and the executor decides recovery.
                  const notifications = bundle.transport.notifications.bind(bundle.transport);
                  bundle.transport.notifications = async function* () {
                    try { yield* notifications(); }
                    catch (error) {
                      if (error instanceof NativeNotificationTransportFailure) {
                        observedExit = { code: error.code, message: error.message };
                        if (failure === "reworded typed exit") error.message = reworded;
                        else Reflect.deleteProperty(error, "code");
                      }
                      throw error;
                    }
                  };
                }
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
      if (failure === survivor) {
        expect(providerPid).toBeGreaterThan(1);
        expect(await readProcessStartedAt(runnerPid)).toBe(startedAt);
        process.kill(runnerPid, "SIGKILL");
        await waitForCondition("Runner alone exits", () => !processAlive(runnerPid));
        expect(processAlive(providerPid)).toBe(true);
      } else if (failure !== "provider failure") await stopOwnedProcessGroup(runnerPid, stateDirectory);
      await heartbeat.drainActiveRunExecutions();

      const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));

      if (failure === "reworded typed exit" || failure === "uncoded original wording") {
        expect(observedExit).toEqual({ code: "native_adopted_runner_exited", message: original });
        const [event] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
          eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "session.failed")));
        const recorded = (event?.payload?.prpEvent as { payload?: Record<string, unknown> } | undefined)?.payload;
        expect(recorded).toMatchObject({ code: "notification_transport_failed",
          message: `Notification transport failed closed: ${failure === "reworded typed exit" ? reworded : original}` });
        expect(recorded?.transportCode).toBe(failure === "reworded typed exit" ? "native_adopted_runner_exited" : undefined);
      }
      if (failure === "provider failure" || failure === "uncoded original wording") {
        expect(failedRun?.errorCode).toBe("native_provider_terminal_failed");
        expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_terminal_failed", nextAttemptAt: null });
        expect(continuationTransports).toEqual([]);
        return;
      }
      // The adopted Runner's exit is runner loss, not a provider verdict on the session.
      expect(failedRun?.error).toContain(failure === "reworded typed exit" ? reworded : original);
      expect.soft(coordinator?.failureCode).toBe("native_session_interrupted");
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
      if (failure === survivor) {
        expect(processAlive(providerPid)).toBe(true);
        expect(failedRun?.runnerProfileJson?.sessionCheckpoint).toMatchObject({ process: {
          providerPid, providerProcessStartedAt: await readProcessStartedAt(providerPid!),
        } });
        expect(continuationTransports).toEqual([]);
        expect(calls.filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].includes(call)))
          .toEqual(["thread/start", "turn/start"]);
        expect(next).toMatchObject({ status: "failed", errorCode: "native_restart_recovery_blocked" });
        expect(settled).toMatchObject({ phase: "terminal_failure", failureCode: "native_restart_recovery_blocked",
          recoveryState: "blocked", failureDetail: { reason: "live_provider_process_without_runner_authority" } });
        expect(settled?.recoveryHistory.at(-1)).toMatchObject({ disposition: "blocked",
          reason: "live_provider_process_without_runner_authority", liveProviderPids: expect.arrayContaining([providerPid]) });
        expect(next?.error).not.toContain("native_session_cleanup_quarantined");
        expect(decision?.status).not.toBe("done");
        return;
      }
      expect(calls.filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].includes(call)))
        .toEqual(["thread/start", "turn/start", "thread/resume", "turn/start", "terminal-result:accepted"]);
      expect(decision?.status).toBe("done");
      expect(settled).toMatchObject({ phase: "committed", leaseOwner: null, nextAttemptAt: null });
      expect.soft(next?.contextSnapshot?.forceFreshSession ?? false).toBe(false);
      expect.soft(next?.nativeSessionId).toBe(native.normalizedSessionId);
      expect.soft(next?.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId });
      expect.soft(continuationTransports).toEqual([{ runId, normalizedSessionId: native.normalizedSessionId, resumed: true, driverSessionId, providerSessionId }]);
      expect(next?.status).toBe("succeeded");
      const successorId = randomUUID();
      const successor = rebindNativeSessionCheckpoint({ previousRun: failedRun!, currentExecution: {
        ...execution, binding: { ...execution.binding, runId: successorId, executionWorkspaceId: successorId },
      } });
      expect(successor?.providerSessionId).toBe(providerSessionId);
      expect(successor).not.toHaveProperty("process");
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)))).toHaveLength(0);
    } finally {
      await stopOwnedProcessGroup(runnerPid, stateDirectory).catch(() => undefined);
      if (failure === survivor && providerPid && processAlive(providerPid)) await stopOwnedProcessGroup(providerPid, stateDirectory);
      for (const bundle of launched) await bundle.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
    }
  }, 120_000);
});
