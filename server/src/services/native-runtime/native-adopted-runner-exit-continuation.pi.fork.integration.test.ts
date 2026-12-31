// A controller restart, real runnerd process loss and the due same-run recovery, with isolated PostgreSQL.
// The provider is the Pi driver boundary (pi_rpc proxy) over an isolated fixture process.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { codexSemanticToolSpecs } from "@paperclipai/paperclip-runner";
import {
  agents,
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
import { PROCESS_IDENTITY_RECORDED, recordNativeLocalProcessStopInTransaction } from "../native-local-process-stop.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { heartbeatService } from "../heartbeat.js";
import { persistHeartbeatRunProcessMetadata } from "../heartbeat/run-lifecycle.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";

describeEmbeddedPostgres("native Pi run adopted after a server restart then loses its runner", () => {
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

  /** A created Pi conversation that survives until its adopted Runner is stopped. */
  const refused = ["absent", "rejected", "missing_identity", "missing_group", "wrong_turn", "unrecoverable", "newer_rejection"] as const;
  async function runPiAdoption(label: string, restoredTurn: "lost" | "live_provider" | typeof refused[number], order?: "timer" | "paused" | "exits_before_claim" | "foreign" | "unknown" | "unrecorded" | "legacy_local" | "recycled_pid") {
    const { companyId, agentId: runAgentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(label, undefined);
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
    const execution = buildNativeExecutionInput({ companyId, agentId: runAgentId, runId, provider: "pi_rpc",
      model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Complete the saved task.",
      workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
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
    const environmentVars = { HOME: home, PATH: process.env.PATH };
    const stateDirectory = scopedRunnerdStateRoot(execution);
    const base = environment.transportOptions(fixture, stateDirectory);
    const firstIdentity = { ...base.prpIdentity, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const report = join(root, "result.json");
    await writeFile(report, JSON.stringify(result));
    const providerState = join(root, "pi-provider-state.json");
    const callsLog = join(root, "pi-provider-calls.log");
    const turnLog = join(root, "pi-provider-turns.log");
    await writeFile(turnLog, "");
    const proxy = join(root, "pi-proxy");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, existsSync, readFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const stateFile = ${JSON.stringify(providerState)};
const reportFile = ${JSON.stringify(report)};
const restarted = existsSync(stateFile);
const childArgs = ['--state-file', stateFile, '--call-log', ${JSON.stringify(callsLog)}, '--durable-turn-ids'];
if (restarted) childArgs.push('--terminal-result-file', reportFile);
else childArgs.push('--linger-after-turn-start');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, childArgs, { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
let continuationStarted = false;
const readState = () => { try { return JSON.parse(readFileSync(stateFile, 'utf8')); } catch { return {}; } };
createInterface({ input: child.stdout }).on('line', line => {
  const frame = JSON.parse(line);
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    const { method, params } = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'thread/read' && restarted && !continuationStarted) {
      const current = readState();
      const old = current.activeTurnId;
      const mode = ${JSON.stringify(restoredTurn)};
      const turns = !old ? []
        : mode === 'absent' ? []
        : mode === 'rejected'
          ? [{ id: old, status: 'failed', error: { code: 'model_not_found', recoverable: false } }]
          : [{ id: mode === 'wrong_turn' ? 'other-turn' : old, status: 'failed',
              error: { code: 'provider_turn_lost_on_restore', recoverable: mode !== 'unrecoverable' } }];
      if (mode === 'newer_rejection') turns.push({ id: 'newer', status: 'failed', error: { code: 'model_not_found', recoverable: false } });
      frame.result = { thread: { id: current.threadId ?? 'codex-thread-1', sessionId: 'pi',
        status: { type: turns.some(turn => turn.status === 'failed' && turn.error?.recoverable === true) ? 'idle' : 'failed' },
        turns } };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({ input: process.stdin }).on('line', line => {
  const { id, method, params } = JSON.parse(line);
  if (id !== undefined) requests.set(id, { method, params });
  if (method === 'turn/start') { continuationStarted = true; appendFileSync(${JSON.stringify(turnLog)}, 'turn\\n'); }
  child.stdin.write(line+'\\n');
});
if (${JSON.stringify(restoredTurn)} !== 'live_provider') process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    const firstOptions = {
      ...base,
      prpIdentity: firstIdentity,
      provider: "pi_rpc" as const,
      piProxyPath: proxy,
      piRpcModel: "example/model",
      codexCommand: fakeCodexAppServer,
      codexArgs: [] as string[],
      environment: environmentVars,
      sourceCodexHome: home,
      runtimeContext,
      runnerRuntimeContext: runtimeContext,
    };
    const first = createRunnerdCodexTransport(firstOptions);
    let runnerPid: number | null = null;
    let providerPid: number | null = null;
    const launched: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const continuationTransports: Array<{ runId: string; normalizedSessionId: string | null; resumed: boolean;
      driverSessionId: string | null; providerSessionId: string | null }> = [];
    try {
      // A committed/sealed Pi conversation exists before the restart.
      const started = await first.transport.request("thread/start", { cwd: root, model: "example/model",
        dynamicTools: codexSemanticToolSpecs(), baseInstructions: runtimeContext.prompt.text });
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
      if (restoredTurn === "missing_group") {
        await db.update(heartbeatRuns).set({ processGroupId: null }).where(eq(heartbeatRuns.id, runId));
      }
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
                  ...firstOptions,
                  runnerBinary: defaultCapabilityRunnerdBinary(), stateDirectory: directory,
                  environment: environmentVars, sourceCodexHome: home,
                  runtimeContext: next.runtimeContext, runnerRuntimeContext: next.runtimeContext,
                  lifecyclePolicy: next.session.lifecyclePolicy,
                  resumeProviderSession: recovery?.persistedSession,
                  providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
                  codexArgs: [],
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
      await waitForCondition("adopted Pi turn starts", async () => {
        if (!adopted) return false;
        const started = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started"))).limit(1);
        return started.length > 0;
      }, 20_000);
      const recorded = { processPid: runnerPid, processGroupId: first.evidence().runnerProcessGroupId, processStartedAt: startedAt };
      expect(recorded.processGroupId).toBeGreaterThan(1);
      if (restoredTurn === "missing_identity") {
        await db.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null })
          .where(eq(heartbeatRuns.id, runId));
      }
      if (restoredTurn === "live_provider") {
        expect(providerPid).toBeGreaterThan(1);
        expect(await readProcessStartedAt(runnerPid)).toBe(startedAt);
        process.kill(runnerPid, "SIGKILL");
        await waitForCondition("Runner alone exits", () => !processAlive(runnerPid));
        expect(processAlive(providerPid)).toBe(true);
      } else {
        await stopOwnedProcessGroup(runnerPid, stateDirectory);
      }
      await heartbeat.drainActiveRunExecutions();

      const [failedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));

      const identities = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, PROCESS_IDENTITY_RECORDED)))
        .orderBy(heartbeatRunEvents.seq);
      expect(identities[0]!.payload).toMatchObject(recorded);
      if (restoredTurn === "missing_identity" || restoredTurn === "missing_group") {
        expect.soft(identities).toHaveLength(1);
        expect.soft(coordinator?.failureDetail?.recoverable).toBe(false);
        if (coordinator?.nextAttemptAt) await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
        await heartbeat.reapOrphanedRuns();
        await heartbeat.drainActiveRunExecutions();
        expect(continuationTransports).toEqual([]);
        expect(await readFile(turnLog, "utf8")).toBe("turn\n");
        return;
      }
      expect(identities).toHaveLength(2);
      expect(identities[1]!.payload).toMatchObject(recorded);
      expect(failedRun).toMatchObject({ ...recorded, processStartedAt: new Date(startedAt) });
      // The adopted Runner's exit is runner loss, not a provider verdict on the Pi session.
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
      if (order === "paused") {
        await db.update(agents).set({ status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"] }).where(eq(agents.id, runAgentId));
        try {
          await heartbeat.reapOrphanedRuns();
          await heartbeat.drainActiveRunExecutions();
          expect(continuationTransports).toEqual([]);
          expect(await readFile(turnLog, "utf8")).toBe("turn\n");
          const [waiting] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
          expect(waiting).toMatchObject({ phase: "retryable_failure", attempt: coordinator!.attempt, leaseOwner: null });
          expect(waiting?.nextAttemptAt?.getTime()).toBeGreaterThan(Date.now());
          if (restoredTurn === "live_provider") {
            expect(processAlive(providerPid)).toBe(true);
            await stopOwnedProcessGroup(providerPid, proxy);
          }
        } finally {
          await db.update(agents).set({ status: "idle", lifecycleState: "ready", lifecycleHolds: [] }).where(eq(agents.id, runAgentId));
        }
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      }
      if (order === "recycled_pid") {
        // The adopted Runner PID now belongs to another live process during one
        // sweep, then that process exits while the original provider survives.
        const { spawn } = await import("node:child_process");
        const helper = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], {
          detached: true, stdio: "ignore",
        });
        const helperPid = helper.pid;
        if (!helperPid) throw new Error("Recycled Runner PID fixture did not start");
        const helperStartedAt = await readProcessStartedAt(helperPid);
        if (!helperStartedAt) throw new Error("Recycled Runner PID start fingerprint unavailable");
        try {
          await db.transaction(async tx => {
            await tx.update(heartbeatRuns).set({
              processPid: helperPid, processGroupId: helperPid,
              processStartedAt: new Date(helperStartedAt),
            }).where(eq(heartbeatRuns.id, runId));
            const [latest] = await tx.select({ id: heartbeatRunEvents.id, payload: heartbeatRunEvents.payload })
              .from(heartbeatRunEvents)
              .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, PROCESS_IDENTITY_RECORDED)))
              .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
            if (!latest) throw new Error("Adopted Runner identity event missing");
            await tx.update(heartbeatRunEvents).set({
              payload: { ...latest.payload, processPid: helperPid, processGroupId: helperPid,
                processStartedAt: new Date(helperStartedAt).toISOString() },
            }).where(eq(heartbeatRunEvents.id, latest.id));
          });
          await heartbeat.reapOrphanedRuns();
          await heartbeat.drainActiveRunExecutions();
          const [livePidRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
          expect(livePidRun).toMatchObject({ status: "failed", errorCode: "native_execution_ownership_unverified" });
          const [waiting] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
          expect(waiting).toMatchObject({ phase: "retryable_failure", leaseOwner: null });
        } finally {
          try { process.kill(-helperPid, "SIGKILL"); } catch {
            try { process.kill(helperPid, "SIGKILL"); } catch { /* already exited */ }
          }
          await waitForCondition("recycled Runner PID exits", () => !processAlive(helperPid));
        }
        await heartbeat.reapOrphanedRuns();
        await heartbeat.drainActiveRunExecutions();
        const [blocked] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const [terminal] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(blocked).toMatchObject({ status: "failed", errorCode: "native_restart_recovery_blocked" });
        expect(terminal).toMatchObject({ phase: "terminal_failure", recoveryState: "blocked",
          failureDetail: { reason: "live_provider_process_without_runner_authority" } });
        expect(continuationTransports).toEqual([]);
        const recycledCalls = (await readFile(callsLog, "utf8")).split("\n");
        expect(recycledCalls.filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].some(prefix => call.startsWith(prefix))))
          .toEqual(["thread/start", "turn/start"]);
        expect(await readFile(turnLog, "utf8")).toBe("turn\n");
        const [recycledDecision] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(recycledDecision?.status).not.toBe("done");
        return;
      }
      const changedSpace = order === "foreign" || order === "unknown" || order === "unrecorded";
      const legacyLocal = order === "legacy_local";
      if (order === "timer" || order === "exits_before_claim" || changedSpace || legacyLocal) {
        // The ordinary due timer can run after the reaper clears the dead Runner
        // and records its stop, before restart recovery claims the surviving child.
        await db.transaction(async tx => {
          await tx.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null })
            .where(eq(heartbeatRuns.id, runId));
          await recordNativeLocalProcessStopInTransaction(tx as unknown as typeof db, failedRun!);
        });
        if (changedSpace) {
          const recordedSpace = order === "unrecorded" ? null : order;
          await db.update(heartbeatRuns).set({ processHostHash: recordedSpace })
            .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
          await db.update(nativeRunFinalizations).set({ controllerHostHash: recordedSpace })
            .where(eq(nativeRunFinalizations.runId, runId));
        }
        if (legacyLocal) {
          await db.update(heartbeatRuns).set({ processHostHash: null })
            .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
        }
        if (!legacyLocal) {
          expect(await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: native.runnerInstanceId })).toEqual([]);
        }
        if (order === "exits_before_claim") {
          // Routing saw the child, but the locked restart check now sees it gone.
          await stopOwnedProcessGroup(providerPid, proxy);
          const restart = await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId], { trigger: "same_run_retry" });
          await heartbeat.drainActiveRunExecutions();
          expect(restart.claims).toEqual([]);
        }
      }
      await heartbeat.reapOrphanedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [settled] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const calls = (await readFile(callsLog, "utf8")).split("\n");
      const [decision] = await db.select().from(issues).where(eq(issues.id, issueId));
      if (changedSpace) {
        expect(settled).toMatchObject({ phase: "terminal_failure", recoveryState: "blocked",
          failureDetail: { reason: "live_provider_process_identity_unverifiable" } });
        expect(continuationTransports).toEqual([]);
        return;
      }
      if (restoredTurn === "live_provider" && order !== "paused" && order !== "exits_before_claim") {
        expect(processAlive(providerPid)).toBe(true);
        expect.soft(failedRun?.runnerProfileJson?.sessionCheckpoint).toMatchObject({ process: {
          providerPid, providerProcessStartedAt: await readProcessStartedAt(providerPid!),
        } });
        expect.soft(next?.errorCode).toBe("native_restart_recovery_blocked");
        expect.soft(settled).toMatchObject({ phase: "terminal_failure", recoveryState: "blocked",
          failureDetail: { reason: "live_provider_process_without_runner_authority" } });
        expect(continuationTransports).toEqual([]);
        expect(await readFile(turnLog, "utf8")).toBe("turn\n");
        expect(decision?.status).not.toBe("done");
        return;
      }
      const resume = restoredTurn === "lost" || order === "paused" || order === "exits_before_claim";
      const expectedCalls = resume
        ? ["thread/start", "turn/start", "thread/resume", "turn/start", "terminal-result:accepted"]
        : ["thread/start", "turn/start", "thread/resume"];
      expect(calls.filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].some(prefix => call.startsWith(prefix))))
        .toEqual(expectedCalls);
      if (!resume) {
        // An absent or non-recoverable Pi turn never grants a replay.
        expect.soft(settled?.phase).toBe("terminal_failure");
        expect.soft(await readFile(turnLog, "utf8")).toBe("turn\n");
        expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)))).toHaveLength(0);
        return { fixture, callsLog, turnLog, continuationTransports };
      }
      expect(decision?.status).toBe("done");
      expect(settled).toMatchObject({ phase: "committed", leaseOwner: null, nextAttemptAt: null });
      expect.soft(next?.contextSnapshot?.forceFreshSession ?? false).toBe(false);
      expect.soft(next?.nativeSessionId).toBe(native.normalizedSessionId);
      expect.soft(next?.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId });
      expect.soft(continuationTransports).toEqual([{ runId, normalizedSessionId: native.normalizedSessionId, resumed: true, driverSessionId, providerSessionId }]);
      expect(next?.status).toBe("succeeded");
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)))).toHaveLength(0);
      // Re-running recovery must not start a duplicate turn or writer.
      await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId]);
      await heartbeat.reapOrphanedRuns();
      await heartbeat.drainActiveRunExecutions();
      const afterRerun = (await readFile(callsLog, "utf8")).split("\n")
        .filter(call => ["thread/start", "thread/resume", "turn/start", "terminal-result:accepted"].some(prefix => call.startsWith(prefix)));
      expect(afterRerun).toEqual(expectedCalls);
      expect(continuationTransports).toHaveLength(1);
      return { fixture, callsLog, turnLog, continuationTransports };
    } finally {
      await stopOwnedProcessGroup(runnerPid, stateDirectory).catch(() => undefined);
      if (restoredTurn === "live_provider" && providerPid && processAlive(providerPid)) {
        await stopOwnedProcessGroup(providerPid, proxy);
      }
      for (const bundle of launched) await bundle.transport.close().catch(() => undefined);
      await first.transport.close().catch(() => undefined);
    }
  }

  realProcessIt("adoption: verified Pi runner exit with the provider process left running", async () => {
    await runPiAdoption(`ADOPTED-PI-LIVE-${randomUUID()}`, "live_provider");
  }, 120_000);

  realProcessIt("the ordinary timer cannot claim a surviving Pi provider after the Runner stop is recorded", async () => {
    await runPiAdoption(`ADOPTED-PI-TIMER-${randomUUID()}`, "live_provider", "timer");
  }, 120_000);

  realProcessIt.each(["foreign", "unknown", "unrecorded"] as const)("does not infer a provider exit from a local PID miss (process space: %s)", async space => {
    await runPiAdoption(`ADOPTED-PI-SPACE-${randomUUID()}`, "lost", space);
  }, 120_000);

  realProcessIt("recovers once when a legacy row has no process host and the controller host is local", async () => {
    await runPiAdoption(`ADOPTED-PI-LEGACY-LOCAL-${randomUUID()}`, "lost", "legacy_local");
  }, 120_000);

  realProcessIt("blocks a surviving Pi provider after a recycled Runner PID is marked unverified and exits", async () => {
    await runPiAdoption(`ADOPTED-PI-RECYCLED-${randomUUID()}`, "live_provider", "recycled_pid");
  }, 120_000);

  realProcessIt("returns a Pi retry to ordinary admission when the child exits before the restart claim", async () => {
    await runPiAdoption(`ADOPTED-PI-LATE-EXIT-${randomUUID()}`, "live_provider", "exits_before_claim");
  }, 120_000);

  realProcessIt("keeps a paused retry while the Pi provider survives, then resumes once after it exits", async () => {
    await runPiAdoption(`ADOPTED-PI-PAUSED-LIVE-${randomUUID()}`, "live_provider", "paused");
  }, 120_000);

  realProcessIt("a paused agent does not resume a dead provider on the adoption retry", async () => {
    await runPiAdoption(`ADOPTED-PI-PAUSE-${randomUUID()}`, "lost", "paused");
  }, 120_000);

  realProcessIt("adoption: verified Pi runner exit resumes once", async () => {
    await runPiAdoption(`ADOPTED-PI-EXIT-${randomUUID()}`, "lost");
  }, 120_000);

  realProcessIt.each(refused)("adoption: %s Pi turn does not grant replay", async mode => {
    await runPiAdoption(`ADOPTED-PI-NO-REPLAY-${mode}-${randomUUID()}`, mode);
  }, 120_000);
});
