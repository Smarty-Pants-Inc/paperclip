import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations,
  statusDecisionEffects, workspaceOperations } from "@paperclipai/db";
import { NATIVE_RUN_FINALIZATION_WORK_QUERY } from "../idle-sleep-safety.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { afterAll, expect, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport, DurablePrpControlPlane }
  from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { waitForWarmPredecessorOfSameRunRetry } from "./remote-warm-session-recovery.js";
import { NativeControllerRecoveryWaitingError } from "./native-controller-recovery.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import {
  closeIdleWarmNativeSessionsForRestart, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession,
  idleWarmNativeSessionOwners, prepareIdleWarmNativeSessionsForSleep, scopedRunnerdStateRoot,
  WARM_IDLE_CLOSE_MAX_RETRIES, warmIdleCloseRetryTiming, warmNativeSessionHeldOnSandbox,
} from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { readStoredTaskRecords, warmCloseFailureEvents, withoutWarmCloseFailureRecords } from "./native-warm-stored-records.fork.test-support.js";

describeEmbeddedPostgres("a warm owner whose idle close failed", () => {
  const environment = nativeRestartFixture();
  const timing = { ...warmIdleCloseRetryTiming };
  afterAll(async () => {
    Object.assign(warmIdleCloseRetryTiming, timing);
    await closeIdleWarmNativeSessionsForRestart();
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  realProcessIt.each(["first write commits", "first write refused", "late refusal", "late commit", "retained runner", "expiry then idle"])(
    "one warning per close reason and a restorable journal after failed idle close: %s", exerciseOwner, 150_000);
  const endings = ["sleep sweep", "failed turn", "failed close", "saved expiry", "forced sweep", "live owner", "stale generation"];
  realProcessIt.each(endings)("the next controller checks the warm owner after finalization: %s", exerciseOwner, 90_000);

  async function exerciseOwner(scenario: string) {
    const checkWait = endings.includes(scenario);
    const failTurn = scenario === "failed turn" || scenario === "failed close";
    // Keep the real schedule's shape, only shorter: fast retries, then a backoff.
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    const { companyId, agentId, runtimeRoot } = environment.current;
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(runtimeRoot, "idle-close-state"));
    const fixture = await environment.seedRun(`IDLE-CLOSE-${randomUUID().slice(0, 6)}`);
    const { db, issueId } = fixture;
    const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const [contract] = await db.select().from(completionContracts).where(and(
      eq(completionContracts.companyId, companyId), eq(completionContracts.issueId, issueId)));
    const workspace = join(runtimeRoot, `idle-close-workspace-${fixture.runId}`);
    const codexHome = join(runtimeRoot, `idle-close-codex-home-${fixture.runId}`);
    await mkdir(workspace, { recursive: true });
    await mkdir(codexHome, { recursive: true });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: checkWait ? 300_000 : 2_000 };
    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: issue!.description, workMode: "standard" },
      taskPrompt: "Read your task and finish.",
      workspace: { id: fixture.runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    });
    const resultFile = join(workspace, "result.json");
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Idle close fixture completed.", completionClaim: {
        contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, fixture.runId)));
    const root = scopedRunnerdStateRoot(execution);
    const journalDirectory = join(root, "control-plane");
    const retained = scenario === "retained runner";
    const expiry = scenario === "expiry then idle";
    const sandbox = retained || expiry || checkWait;
    const stateDirectory = join(workspace, ".paperclip-runtime", "paperclip-runner", "sessions",
      createHash("sha256").update(fixture.native.normalizedSessionId).digest("hex"), "runner");
    const children: ChildProcess[] = [];
    let unresponsive = false, inventories = 0;
    const signals: string[] = [];
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "fixture",
      environmentId, leaseId, remoteCwd: workspace, sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: false, nativeSyncOut: false,
        persistentProcessSessions: false, independentControlCommands: true, incrementalSessionOutput: false,
        concurrentSyncOperations: false, duplexCommandStream: false },
      runner: { async execute({ command, args = [], timeoutMs }) {
        const label = args[2];
        if (unresponsive && label === "paperclip-runner-port-holders" && ++inventories <= 2) throw new Error("inventory unavailable");
        const signal = label === "paperclip-runner-port-holder-check" && args[8];
        if (signal && (Number(args[6]) !== children[0]?.pid || !args[3]?.startsWith(`${stateDirectory}/`))) throw new Error("not our Runner");
        const startedAt = new Date().toISOString();
        const result = spawnSync(command, args, { cwd: workspace, timeout: timeoutMs, encoding: "utf8" });
        if (result.error) throw result.error;
        if (signal && result.status === 0) {
          signals.push(signal);
          children[0]!.kill("SIGCONT");
        }
        return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false,
          stdout: result.stdout, stderr: result.stderr };
      } } };
    if (sandbox) {
      await db.insert(environments).values({ id: environmentId, name: `Box ${fixture.runId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: fixture.runId,
        issueId, provider: "fixture", providerLeaseId, leasePolicy: "reuse_by_environment" });
    }
    let runnerExited: boolean | undefined;
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: fixture.native.runnerInstanceId,
      environment: { CODEX_HOME: codexHome, PATH: process.env.PATH },
      codexTransportFactory: () => createRunnerdCodexTransport({ ...environment.transportOptions(fixture, root),
        onEvidence: evidence => { runnerExited = evidence.runnerExited; },
        codexArgs: ["--state-file", join(workspace, "provider.json"), "--terminal-result-file", resultFile,
          "--call-log", join(workspace, "calls.log"), "--durable-turn-ids"],
        runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: codexHome,
        environment: { CODEX_HOME: codexHome, PATH: process.env.PATH }, closeGraceMs: 1_000, lifecyclePolicy,
        ...(retained ? { runnerStateDirectory: stateDirectory, runnerReconnectGraceMs: 60_000,
          runnerProcessLauncher: (spec: import("../../vendor/paperclip-runner/index.js").RunnerProcessLaunchSpec) => {
            const child = spawn(spec.command, spec.args, { cwd: spec.cwd, env: spec.environment, stdio: "ignore" });
            children.push(child);
            return { child, isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null,
              completion: new Promise<{ code: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string }>((resolve, reject) => {
                child.once("error", reject);
                child.once("exit", (code, signal) => resolve({ code, signal, stdout: "", stderr: "" }));
              }) };
          } } : {}),
        prpIdentity: identity }).transport });
    const identity = { runnerInstanceId: fixture.native.runnerInstanceId, environmentLeaseId: fixture.native.environmentLeaseId,
      runId: fixture.runId, normalizedSessionId: fixture.native.normalizedSessionId,
      turnId: `turn-${fixture.runId}`, itemId: `item-${fixture.runId}` };
    const failureEvents = async () => warmCloseFailureEvents(await readStoredTaskRecords(db, { companyId, issueId }), fixture.runId);
    const restartRoot = await mkdtemp(join(runtimeRoot, "idle-close-restart-"));

    const delayed = scenario.startsWith("late");
    const refuse = scenario === "late refusal" || scenario === "first write refused";
    const intercept = delayed || refuse;
    const lock = Math.floor(Math.random() * 2_000_000_000);
    let attempts = 0;
    try {
      if (intercept) await db.execute(sql.raw(`
        create sequence warm_close_event_attempts;
        create function intercept_warm_close_event() returns trigger language plpgsql as $$
        begin
          if new.event_type = 'native.warm_session_close_failed' and new.company_id = '${companyId}' and new.run_id = '${fixture.runId}'
              and nextval('warm_close_event_attempts') = 1 then
            perform pg_advisory_xact_lock(${lock});
            ${refuse ? "raise exception 'warm close event refused once';" : ""}
          end if;
          return new;
        end $$;
        create trigger intercept_warm_close_event before insert on heartbeat_run_events
          for each row execute function intercept_warm_close_event();`));
      // A missing instruction file fails the turn after result acceptance. In one case the stopped
      // collection also fails until the file returns: the first close must leave a retryable owner.
      const missing = join(workspace, "removed-instruction");
      const running = executePaperclipNativeSession({ db, execution, backend, useRunnerd: true,
        runnerExecutionTarget: sandbox ? target : undefined, runnerIngressAuthorized: sandbox,
        instructionWorkingCopy: { hasChanges: async () => { if (failTurn) await readFile(missing); return false; },
          collectStopped: async () => { if (scenario === "failed close") await readFile(missing); }, retirementFailed: async () => { attempts++; } },
        runnerInstanceId: fixture.native.runnerInstanceId, turnTimeoutMs: 30_000 });
      if (failTurn) await expect(running).rejects.toMatchObject({ code: "ENOENT" });
      else await expect(running).resolves.toMatchObject({ exitCode: 0, timedOut: false });
      if (checkWait) {
        const runId = fixture.runId;
        const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
        const held = () => warmNativeSessionHeldOnSandbox({ environmentId, providerLeaseId, ownerRunId: runId });
        const before = await readOwner();
        expect(before.resultId).toBeTruthy();
        expect(held()).toBe(scenario !== "failed turn");
        if (scenario === "failed close") {
          expect(before.failureDetail?.warmSessionClosed).toBeUndefined();
          expect(before.failureDetail?.warmSessionEnded).toBeUndefined();
          await writeFile(missing, "restored");
          await waitForCondition("a failed turn's close is retried", () => !held(), 8_000);
        }
        if (scenario === "stale generation") await db.update(nativeRunFinalizations)
          .set({ controllerGeneration: before.controllerGeneration + 1 }).where(eq(nativeRunFinalizations.runId, runId));
        const staysWarm = scenario === "live owner" || scenario === "sleep sweep";
        if (!failTurn && !staysWarm) {
          expect(await closeWarmNativeSessionsForEnvironment({ db, environmentId, providerLeaseId, ownerRunId: runId,
            reason: "warm window ended", forceStopUnsettled: scenario === "forced sweep" })).toMatchObject({ closed: 1, failed: 0 });
        }
        expect(runnerExited).toBe(!staysWarm);
        // Both the finalizer claim and the status commit normally clear the previous failure detail.
        await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
        const finalized = await readOwner();
        expect(finalized).toMatchObject({ phase: "committed", resultId: before.resultId });
        if (scenario === "sleep sweep") {
          // Complete the other durable work so only the real close receipt can change the idle decision.
          await db.update(heartbeatRuns).set({ costAccountingPending: false }).where(eq(heartbeatRuns.id, runId));
          await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId,
            phase: "workspace_finalize", status: "succeeded", finishedAt: new Date() });
          await db.update(statusDecisionEffects).set({ deliveryState: "delivered", deliveredAt: new Date(), nextAttemptAt: null })
            .where(eq(statusDecisionEffects.decisionId, finalized.decisionId!));
          const pending = async () => (await db.execute(sql`${sql.raw(NATIVE_RUN_FINALIZATION_WORK_QUERY)} AND f.run_id = ${runId}`)).length > 0;
          expect(await pending()).toBe(false);
          await prepareIdleWarmNativeSessionsForSleep({ canRetire: () => true });
          expect(held()).toBe(false);
          expect(runnerExited).toBe(true);
          const closed = await readOwner();
          expect(closed.failureDetail?.warmSessionClosed).toMatchObject({ controllerBootId: before.controllerBootId });
          expect(await pending()).toBe(false);
          const { controllerBootId, controllerGeneration } = closed;
          const legacy = { controllerBootId, at: new Date().toISOString() };
          const saved = { ...legacy, controllerGeneration };
          const ended = { ...saved, disposition: "ended_not_saved" };
          const checkDetail = async (failureDetail: Record<string, unknown>, work: boolean) => {
            await db.update(nativeRunFinalizations).set({ failureDetail }).where(eq(nativeRunFinalizations.runId, runId));
            expect(await pending(), JSON.stringify(failureDetail)).toBe(work);
          };
          await checkDetail({ warmSessionClosed: legacy }, false);
          await checkDetail({ warmSessionEnded: ended }, false);
          for (const detail of [
            { warmSessionClosed: saved, retry: true }, { warmSessionEnded: ended, retry: true },
            { warmSessionClosed: { ...saved, retry: true } }, { warmSessionEnded: { ...ended, disposition: "pending" } },
            { warmSessionClosed: { ...legacy, controllerBootId: randomUUID() } },
            { warmSessionEnded: { ...ended, controllerGeneration: controllerGeneration + 1 } },
            { warmSessionClosed: { ...saved, at: "not a timestamp" } }, { warmSessionClosed: { ...saved, at: "2026-02-31T00:00:00.000Z" } },
            { warmSessionEnded: legacy }, { warmSessionClosed: null }, {},
          ]) await checkDetail(detail, true);
          await db.update(nativeRunFinalizations).set({ failureDetail: closed.failureDetail, nextAttemptAt: new Date() })
            .where(eq(nativeRunFinalizations.runId, runId));
          expect(await pending()).toBe(true);
          return;
        }
        const [ownerRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        expect(ownerRun!.status).toBe("succeeded");
        const checkpoint = ownerRun!.runnerProfileJson?.sessionCheckpoint as { providerSessionId: string };
        expect(checkpoint.providerSessionId).toBeTruthy();
        // As in the hand-over fixture, name the holder's live PID under a different boot to read
        // the wait from its peer. Preserve the binding of any real receipts the close wrote.
        const other = randomUUID(), leaseOwner = randomUUID(), next = randomUUID();
        await db.update(nativeRunFinalizations).set({ controllerBootId: other,
          failureDetail: sql`replace(${nativeRunFinalizations.failureDetail}::text, ${finalized.controllerBootId}, ${other})::jsonb` })
          .where(eq(nativeRunFinalizations.runId, runId));
        const followup = { ...execution, binding: { ...execution.binding, runId: next } };
        await db.insert(heartbeatRuns).values({ id: next, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
          nativeSessionId: ownerRun!.nativeSessionId, invocationSource: "automation", contextSnapshot: { issueId },
          runnerProfileJson: { nativeExecutionInput: followup, sessionCheckpoint: { providerSessionId: checkpoint.providerSessionId } } });
        await db.insert(nativeRunFinalizations).values({ runId: next, companyId, issueId, phase: "observed", leaseOwner,
          controllerBootId: before.controllerBootId, recoveryHistory: [{ disposition: "same_run_resume", controllerBootId: before.controllerBootId,
            evidence: { waitingForOwner: { runId, controllerBootId: other } } }] });
        const check = () => waitForWarmPredecessorOfSameRunRetry({ db, execution: followup, leaseOwner });
        if (scenario === "live owner" || scenario === "stale generation") {
          expect(finalized.failureDetail?.warmSessionClosed).toBeUndefined();
          expect(finalized.failureDetail?.warmSessionEnded).toBeUndefined();
          await expect(check()).rejects.toBeInstanceOf(NativeControllerRecoveryWaitingError);
        } else {
          await expect(check()).resolves.toBeUndefined();
          if (scenario === "saved expiry") expect(finalized.failureDetail?.warmSessionClosed).toMatchObject({ controllerBootId: before.controllerBootId });
          else {
            expect(finalized.failureDetail?.warmSessionClosed).toBeUndefined();
            expect(finalized.failureDetail?.warmSessionEnded).toMatchObject({ controllerBootId: before.controllerBootId,
              controllerGeneration: before.controllerGeneration, disposition: "ended_not_saved" });
          }
          // Losing the receipt's generation while keeping its boot also restores the wait.
          await db.update(nativeRunFinalizations).set({ controllerGeneration: finalized.controllerGeneration + 1 })
            .where(eq(nativeRunFinalizations.runId, runId));
          await expect(check()).rejects.toBeInstanceOf(NativeControllerRecoveryWaitingError);
          await db.update(nativeRunFinalizations).set({ controllerGeneration: finalized.controllerGeneration,
            leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 60_000) })
            .where(eq(nativeRunFinalizations.runId, runId));
          await expect(check()).rejects.toBeInstanceOf(NativeControllerRecoveryWaitingError);
        }
        return;
      }
      if (retained) {
        // An unreachable live Runner cannot complete suspension. Its real sandbox retirement scripts must
        // check the exact process identity again when the inventory becomes available.
        const child = children[0]!;
        const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
        const start = (await readFile(`/proc/${child.pid}/stat`, "utf8")).split(" ")[21];
        await writeFile(join(stateDirectory, "runner-process.identity"),
          [randomUUID(), child.pid, new Date().toISOString(), identity.runnerInstanceId, `linux:${boot}:${start}`, ""].join("\n"));
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, fixture.runId)));
        expect(child.kill("SIGSTOP")).toBe(true);
        unresponsive = true;
      } else {
        // The run is parked, warm. Its owner's idle close cannot write the control-plane journal.
        await chmod(journalDirectory, 0o500);
      }
      expect(idleWarmNativeSessionOwners().map(owner => owner.runId)).toContain(fixture.runId);
      // What a restart reads back for this run: its row, finalization, accepted result and events. (A local run
      // saves no controller checkpoint.)
      const stored = await readStoredTaskRecords(db, { companyId, issueId });
      expect(stored.results).toMatchObject([{ runId: fixture.runId, schemaStatus: "accepted" }]);
      if (scenario === "first write commits") {
        const unrelated = await readStoredTaskRecords(db, { companyId: randomUUID(), issueId });
        for (const [table, rows] of Object.entries(unrelated)) expect(rows, table).toHaveLength(0);
      }

      const owned = () => idleWarmNativeSessionOwners().some(owner => owner.runId === fixture.runId);
      const exhausted = () => waitForCondition("all three fast checks completed", () => attempts === WARM_IDLE_CLOSE_MAX_RETRIES + 1 && owned(), 20_000);
      if (expiry) {
        // The expiry sweep and the timer it arms are distinct causes, even on the same owner.
        const sweep = await closeWarmNativeSessionsForEnvironment({ db, environmentId, providerLeaseId,
          ownerRunId: fixture.runId, reason: "warm window ended", forceStopUnsettled: false, retryIdleCloseOnFailure: true });
        expect(sweep).toMatchObject({ closed: 0, busy: 0, failed: 1 });
        await exhausted();
      } else if (delayed) {
        // Block only this insert, not the other pool connections. The trigger has taken the sequence value,
        // but the first transaction is still open when the last bounded retirement check ends.
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(${lock})`);
          await exhausted();
          const [first] = await tx.execute(sql`select is_called, last_value from warm_close_event_attempts`);
          expect(first?.is_called).toBe(true);
          expect(Number(first?.last_value)).toBe(1);
          expect(await failureEvents()).toEqual([]);
        });
      } else if (retained) {
        await waitForCondition("exact retained Runner retired", () => !warmNativeSessionHeldOnSandbox({ environmentId, providerLeaseId,
          ownerRunId: fixture.runId }) && (children[0]!.exitCode !== null || children[0]!.signalCode !== null), 20_000);
        expect(signals).toEqual(["TERM"]);
        expect(attempts).toBe(3);
        expect(inventories).toBeGreaterThanOrEqual(3);
      } else await exhausted();
      await vi.waitFor(async () => {
        const events = await failureEvents();
        if (expiry) {
          expect(events.map(row => row.payload?.reason).sort()).toEqual(["warm native session idle timeout", "warm window ended"]);
        } else expect(events).toHaveLength(1);
      }, { timeout: 5_000, interval: 100 });
      if (intercept) {
        const [writes] = await db.execute(sql`select last_value from warm_close_event_attempts`);
        expect(Number(writes?.last_value)).toBe(refuse ? 2 : 1);
      }
      expect(owned()).toBe(!retained);
      // No failed close deletes or rewrites a stored record of the run; it only records its failure.
      const afterRetries = await readStoredTaskRecords(db, { companyId, issueId });
      expect(withoutWarmCloseFailureRecords(afterRetries, fixture.runId)).toEqual(withoutWarmCloseFailureRecords(stored, fixture.runId));

      // The fault is fixed. A restart reads the journal as it was last saved: the run is there, settled.
      await chmod(journalDirectory, 0o700);
      await cp(journalDirectory, join(restartRoot, "control-plane"), { recursive: true });
      const plane = new DurablePrpControlPlane({ identity, stateDirectory: join(restartRoot, "control-plane"),
        expectedRunnerVersion: "fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
      try {
        await plane.start();
        expect(plane.semanticToolResultsSettled()).toBe(true);
        expect(plane.store.state.commands.some(command => command.type === "turn.start" && command.status === "completed")).toBe(true);
        expect(plane.store.state.committedEvents.some(event => event.eventType === "run.terminal")).toBe(true);
      } finally {
        await plane.stop();
      }
    } finally {
      if (checkWait) await closeWarmNativeSessionsForEnvironment({ db, environmentId, providerLeaseId, reason: "fixture cleanup" });
      for (const child of children) if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      if (intercept) await db.execute(sql.raw(`drop trigger if exists intercept_warm_close_event on heartbeat_run_events;
        drop function if exists intercept_warm_close_event(); drop sequence if exists warm_close_event_attempts;`));
      await chmod(journalDirectory, 0o700).catch(() => undefined);
      await rm(workspace, { recursive: true, force: true });
      await rm(codexHome, { recursive: true, force: true });
      await rm(restartRoot, { recursive: true, force: true });
    }
  }
});
