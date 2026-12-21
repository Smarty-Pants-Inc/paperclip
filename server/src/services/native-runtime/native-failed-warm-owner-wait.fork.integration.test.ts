// Fork-only: a run of a warm session that meets its predecessor's controller on another controller waits while that
// controller still holds the session warm, and goes once that controller says it does not: it closed the session,
// or it ended the predecessor without keeping one (a failed turn, or a finished turn whose session was not kept).
// The waiting run must not wait out the idle bound on the controller's liveness alone.
// The harness is the one of warm-close-admission: the real Runner, the deterministic provider, the real executor and
// the real owner wait. The owner's Runner path is the real runnerd binary, so the cases run only where it is built.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, completionContracts, environments, heartbeatRuns,
  issues, nativeRunFinalizations, principalPermissionGrants, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { agentInstructionWorkingCopyService } from "../agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../agent-instructions.js";
import { createHeartbeatInstructionWorkingCopy } from "../heartbeat/instruction-working-copy.js";
import { buildEffectiveRunSessionConfigMetadata } from "../heartbeat/workspaces.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { closeIdleWarmNativeSessionsForRestart, buildNativeHarnessBackupManifestStreamed,
  executePaperclipNativeSession, idleWarmNativeSessionOwners, readNativeSessionIdleWork,
  runnerdAuthorityLifecycle, verifyNativeHarnessBackupStreamed } from "./native-session-executor.js";
import { resolveHeartbeatNativeRuntimeMode } from "./runtime-mode.js";
import { deferNativeControllerRecovery, NativeControllerRecoveryWaitingError } from "./native-controller-recovery.js";
import { waitForLiveWarmSessionOwner } from "./remote-warm-session-recovery.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";

const IDLE_TIMEOUT_MS = 60_000;

type WarmTurn = {
  db: Db;
  companyId: string;
  agentId: string;
  issueId: string;
  runId: string;
  execution: NativeExecutionInputV1;
  runner: ReturnType<typeof createRunnerdCodexTransport>;
  outcome: string;
  root: string;
  stateDirectory: string;
  runnerInstanceId: string;
  environmentId: string;
  providerLeaseId: string;
};

describeEmbeddedPostgres("a run waiting on its predecessor's warm owner after the predecessor failed", () => {
  const fixture = nativeRestartFixture();
  // The native CI lane promises the binaries. Missing binaries there are a failure, not a skip.
  const runCase = process.env.PAPERCLIP_CI_NATIVE_RUNNER_LANE === "1" ? it : realProcessIt;

  /** Run one warm turn on the real Runner. A failed turn is a result accepted, then refused after acceptance because
   * the run's wake changed (the post-result failure road of warm-close-admission's "failed turn"). When `existing` is
   * given, the turn runs on that warm session's real session directory and controller through the real `run.attach`
   * path. */
  async function runWarmTurn(label: string, turn: "succeeds" | "fails" | "succeeds without keeping the session",
    options: { existing?: WarmTurn; tamperAdmission?: boolean } = {}): Promise<WarmTurn> {
    const previous = options.existing;
    let db: Db, companyId: string, agentId: string, issueId: string, runId: string;
    let execution: NativeExecutionInputV1;
    let runner: ReturnType<typeof createRunnerdCodexTransport>;
    let backend: ReturnType<typeof createNativeSessionBackend>;
    let root: string, stateDirectory: string, runnerInstanceId: string;
    let environmentId: string, providerLeaseId: string;
    let production: ReturnType<typeof createHeartbeatInstructionWorkingCopy> | undefined;
    let canonicalInstructions: string | undefined;
    let trigger: string | null = null;
    if (previous) {
      ({ db, companyId, agentId, issueId, root, stateDirectory, runnerInstanceId, runner,
        environmentId, providerLeaseId } = previous);
      runId = randomUUID();
      execution = { ...previous.execution, binding: { ...previous.execution.binding, runId,
        executionWorkspaceId: runId } } as NativeExecutionInputV1;
      const [priorRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, previous.runId));
      if (!priorRun) throw new Error("prior warm run row missing");
      await db.insert(heartbeatRuns).values({
        id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
        invocationSource: priorRun.invocationSource, triggerDetail: priorRun.triggerDetail,
        contextSnapshot: priorRun.contextSnapshot, nativeSessionId: previous.execution.session.normalizedSessionId,
        runnerInstanceId: priorRun.runnerInstanceId,
        completionContractId: priorRun.completionContractId,
        completionContractSha256: options.tamperAdmission ? "0".repeat(64) : priorRun.completionContractSha256,
        responsibleUserId: priorRun.responsibleUserId,
        runnerProfileJson: { ...(priorRun.runnerProfileJson ?? {}), nativeExecutionInput: execution },
      });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      backend = createNativeSessionBackend(execution, {
        runnerInstanceId,
        codexTransportFactory: () => runner.transport,
      });
    } else {
      const first = await fixture.seedRun(`${label}-${randomUUID().slice(0, 8)}`);
      ({ db, issueId, runId } = first);
      ({ companyId, agentId } = fixture.current);
      runnerInstanceId = first.native.runnerInstanceId;
      const { runtimeRoot } = fixture.current;
      root = join(runtimeRoot, runId);
      const proxy = join(root, "pi-proxy"), report = join(root, "result.json");
      stateDirectory = join(root, "session");
      await mkdir(root);
      await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${root}/state.json' --durable-turn-ids --terminal-result-file '${report}'\n`, { mode: 0o700 });
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      execution = {
        schema: "paperclip.native-execution-input.v1",
        binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "pi_rpc", model: "example/model" },
        task: { identifier: issueId, title: "Warm owner wait", description: null, prompt: "Finish the task.", workMode: "standard" },
        workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: first.native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
          lifecyclePolicy: { mode: "warm", idleTimeoutMs: IDLE_TIMEOUT_MS } },
        completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
        completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
          criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...first.preparedProfile, nativeExecutionInput: execution } })
        .where(eq(heartbeatRuns.id, runId));
      if (turn === "fails") {
        const wakeTrigger = trigger = `owner_wait_wake_${runId.replaceAll("-", "")}`;
        await db.execute(sql.raw(`create or replace function ${wakeTrigger}() returns trigger language plpgsql as $$
          begin update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('paperclipWake',
            jsonb_build_object('externalChatProvider','slack','fallbackFetchNeeded',true,'checkedOutByHarness',true,
            'commentIds',jsonb_build_array(new.id),'latestCommentId',new.id,'commentWindow',jsonb_build_object('requestedCount',1)))
            where id=new.run_id; return new; end $$;
          create or replace trigger ${wakeTrigger} after insert on native_run_results for each row
          when (new.run_id = '${runId}'::uuid) execute function ${wakeTrigger}()`));
      }
      runner = createRunnerdCodexTransport({ ...fixture.transportOptions(first, stateDirectory),
        controlPlaneRegistration: (authority, identity) => registerRunnerPrpAuthority({
          companyId, runId: identity?.runId ?? first.runId, authority,
        }),
        provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model", lifecyclePolicy: execution.session.lifecyclePolicy });
      backend = createNativeSessionBackend(execution, { runnerInstanceId, codexTransportFactory: () => runner.transport });
      environmentId = randomUUID();
      providerLeaseId = randomUUID();
      await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
      // Registered instruction edits need a stopped-provider collection, so the finished turn's session is closed at
      // its release instead of kept warm. Use the real managed copy, checkpoint and stopped collector on fixture data.
      if (turn === "succeeds without keeping the session") {
        const member = randomUUID();
        await db.insert(authUsers).values({ id: member, name: "Member", email: `${member}@example.invalid`,
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member,
          membershipRole: "owner", status: "active" });
        await db.update(companies).set({ defaultResponsibleUserId: member }).where(eq(companies.id, companyId));
        const canonical = canonicalInstructions = resolveManagedInstructionsRoot({ companyId, id: agentId, name: "", adapterConfig: {} });
        await mkdir(canonical, { recursive: true });
        await writeFile(join(canonical, "AGENTS.md"), "Initial instructions");
        const config = { provider: "pi_rpc", model: "example/model", instructionsBundleMode: "managed",
          instructionsRootPath: canonical, instructionsEntryFile: "AGENTS.md" };
        const [agent] = await db.update(agents).set({ adapterConfig: config, status: "running" })
          .where(eq(agents.id, agentId)).returning();
        const [owner] = await db.update(heartbeatRuns).set({ responsibleUserId: member })
          .where(eq(heartbeatRuns.id, runId)).returning();
        await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId,
          membershipRole: "member", status: "active" }).onConflictDoNothing();
        await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: member,
          permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
        const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType,
          effectiveAdapterConfig: config, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null,
          environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] });
        const instructionCopies = agentInstructionWorkingCopyService(db);
        production = createHeartbeatInstructionWorkingCopy({ db, agent: agent!, readRun: () => owner!, instructionCopies, context: {},
          session: { taskSession: null, taskSessionForRun: null, sessionConfigMetadata },
          workspace: { executionTarget: null, executionWorkspace: execution.workspace, persistedExecutionWorkspace: null },
          appendRunEvent: async (_, event) => {
            await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: event.eventType, payload: event.payload });
          } });
        // Prepared without warm checkpointing so the edit needs the real stopped-provider collection this case is
        // about; the working copy, hasChanges and collectStopped are the production implementations.
        await production.prepare({ runtimeConfig: config, hasInstructionFilesystem: true,
          nativeLifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
          nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: owner!, enabled: true, runtimeConfig: config,
            adapterConfig: config, agent: agent!, issue: { id: issueId, workMode: "standard" }, target: null, workspaceId: null }) });
        const copy = production.instructionCopy!;
        await writeFile(join(copy.localRoot, copy.entryFile), `Instruction edit for ${runId}`);
      }
    }
    let outcome: string;
    try {
      outcome = await executePaperclipNativeSession({ db, execution, backend,
        runnerInstanceId: previous?.runnerInstanceId ?? runnerInstanceId,
        postResultWarmReleaseTimeoutMs: 30_000,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, remoteCwd: root,
          sandboxLeaseAcquisition: { outcome: "created", providerLeaseId } },
        ...(production ? { instructionWorkingCopy: production.nativeInstructionWorkingCopy() } : {}),
      }).then(() => "succeeded", (error: Error) => error.message);
      if (canonicalInstructions) {
        expect(await readFile(join(canonicalInstructions, "AGENTS.md"), "utf8")).toBe(`Instruction edit for ${runId}`);
      }
    } finally {
      if (trigger) await db.execute(sql.raw(`drop trigger if exists ${trigger} on native_run_results; drop function if exists ${trigger}()`));
    }
    // What heartbeat writes when it ends the run: the run is over; the controller row is the executor's own.
    const status = outcome === "succeeded" ? "succeeded" : "failed";
    await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    return { db, companyId, agentId, issueId, runId, execution, runner, outcome, root, stateDirectory,
      runnerInstanceId: previous?.runnerInstanceId ?? runnerInstanceId, environmentId, providerLeaseId };
  }

  /** A later run of the session waits on the predecessor's controller through the real wait, which asks that
   * controller to hand the session over (a database work hint naming it and the predecessor run). Returns the first
   * close record the predecessor's row carries within the bound, or null. */
  async function askAsWaitingRun(input: { db: Db; companyId: string; agentId: string; issueId: string; runId: string;
    execution: NativeExecutionInputV1; boundMs?: number }) {
    const { db, companyId, agentId, issueId } = input;
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", invocationSource: "assignment", nativeSessionId: input.execution.session.normalizedSessionId,
      runnerProfileJson: { nativeExecutionInput: { ...input.execution, binding: { ...input.execution.binding, runId: id } } } });
    await db.update(issues).set({ executionRunId: id }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: id, phase: "observed" });
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId: id, retryAt: new Date(Date.now() + 5_000),
      waitingForOwner: { runId: input.runId, controllerBootId: currentControllerBootId() } });
    const deadline = Date.now() + (input.boundMs ?? 10_000);
    for (;;) {
      const [row] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, input.runId));
      const closed = (row?.detail as Record<string, unknown> | null)?.warmSessionClosed;
      if (closed || Date.now() > deadline) return (closed ?? null) as Record<string, unknown> | null;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  /** The waiting run's own first check, as the controller of a later run of the session makes it. In one test process
   * the owner is told apart by its boot id alone: the row (and its close record, when there is one) are renamed to a
   * boot id this process does not hold, keeping this live process's pid, start time and host, so the real wait reads
   * a live owner on another controller. */
  async function waitOnOwnerFromAnotherController(db: Db, companyId: string, runId: string,
    execution: NativeExecutionInputV1, runnerInstanceId: string) {
    const foreign = randomUUID();
    await db.execute(sql`update native_run_finalizations set controller_boot_id = ${foreign},
      failure_detail = case when failure_detail ? 'warmSessionClosed'
        then jsonb_set(failure_detail, '{warmSessionClosed,controllerBootId}', to_jsonb(${foreign}::text)) else failure_detail end
      where company_id = ${companyId} and run_id = ${runId}`);
    const successor = { ...execution, binding: { ...execution.binding, runId: randomUUID() } };
    const [prior] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const checkpointRoot = join(fixture.current.runtimeRoot, `checkpoint-${runId}-${foreign}`);
    const backupRoot = join(checkpointRoot, "failover-backups", "current");
    await mkdir(join(backupRoot, "runner"), { recursive: true });
    const identity = { runnerInstanceId, environmentLeaseId: execution.binding.executionWorkspaceId,
      runId, normalizedSessionId: execution.session.normalizedSessionId! };
    await writeFile(join(backupRoot, "runner", "runner-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.state.v1", lifecycle: "suspended", ...identity }));
    const completedAt = new Date(prior!.finishedAt!.getTime() - 60_000).toISOString();
    const manifest = await buildNativeHarnessBackupManifestStreamed({ backupRoot, execution: successor, runnerInstanceId,
      sourceProviderLeaseId: randomUUID(), providerSessionIdentity: { providerSessionId: `provider-${runId}` }, completedAt });
    await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(manifest));
    const at = async (now: Date) => waitForLiveWarmSessionOwner({ db, execution: successor, priorRunId: runId,
      checkpointedAt: async () => {
        const backup = await verifyNativeHarnessBackupStreamed({ db, root: checkpointRoot, execution: successor, runnerInstanceId });
        if (!backup) throw new Error("fixture harness backup did not verify");
        const lifecycle = runnerdAuthorityLifecycle(backup.root, identity);
        if (lifecycle !== "suspended") throw new Error(`fixture harness backup lifecycle was ${lifecycle}`);
        return new Date(backup.manifest.completedAt);
      }, now }).then(() => null, (error: unknown) => error);
    return {
      foreign,
      finishedAt: prior!.finishedAt!,
      at,
      restore: () => db.execute(sql`update native_run_finalizations set controller_boot_id = ${currentControllerBootId()},
        failure_detail = case when failure_detail ? 'warmSessionClosed'
          then jsonb_set(failure_detail, '{warmSessionClosed,controllerBootId}', to_jsonb(${currentControllerBootId()}::text)) else failure_detail end
        where company_id = ${companyId} and run_id = ${runId}`),
    };
  }

  async function markClosing(db: Db, companyId: string, runId: string, controllerBootId: string) {
    await db.update(nativeRunFinalizations).set({
      failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) ||
        ${JSON.stringify({ warmSessionClosing: { controllerBootId, at: new Date().toISOString() } })}::jsonb`,
    }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
  }

  async function settleClosingRecord(db: Db, companyId: string, runId: string, controllerBootId: string) {
    await db.update(nativeRunFinalizations).set({
      failureDetail: sql`(coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) - 'warmSessionClosing') ||
        ${JSON.stringify({ warmSessionClosed: { controllerBootId, at: new Date().toISOString() } })}::jsonb`,
    }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
  }

  const describeWait = (wait: unknown) => wait instanceof NativeControllerRecoveryWaitingError
    ? { waiting: true, retryAt: wait.retryAt.toISOString(), owner: wait.owner ?? null } : { waiting: false, error: wait ? String(wait) : null };

  for (const turn of ["fails", "succeeds without keeping the session"] as const) {
    runCase(`goes once the predecessor's live controller says it holds no warm session: the turn ${turn}`, async () => {
      const { db, companyId, agentId, issueId, runId, execution, runner, outcome, runnerInstanceId } =
        await runWarmTurn(turn === "fails" ? "FAILED" : "NOTKEPT", turn);
      try {
        expect(outcome).toBe(turn === "fails" ? "native_session_lease_lost" : "succeeded");
        // The run's end closed the session: this controller holds nothing for it, and is still alive.
        await expect.poll(() => readNativeSessionIdleWork(), { timeout: 30_000 }).toBe("none");
        expect(idleWarmNativeSessionOwners().filter(owner => owner.runId === runId)).toEqual([]);
        const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(row!.controllerBootId).toBe(currentControllerBootId());
        const recordedAtEnd = (row!.failureDetail as Record<string, unknown> | null)?.warmSessionClosed ?? null;
        const answer = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution });
        const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
        const first = describeWait(await view.at(new Date()));
        const nearIdleBound = describeWait(await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS - 1_000)));
        console.log(`OBSERVED ${turn}: ${JSON.stringify({ outcome, failureCode: row!.failureCode, recordedAtEnd,
          answerToTheWait: answer, waiterCheck: first, waiterCheckOneSecondBeforeIdleTimeout: nearIdleBound })}`);
        expect(answer).toMatchObject({ controllerBootId: currentControllerBootId(), notHeld: true });
        expect(first).toEqual({ waiting: false, error: null });
        expect(nearIdleBound).toEqual({ waiting: false, error: null });
        await view.restore();
      } finally {
        await closeIdleWarmNativeSessionsForRestart();
        await runner.transport.close();
      }
    }, 120_000);
  }

  // Review point: this process may have let go of the session (for example, it detached a released Runner) while a
  // later run of the same session, on another controller, has it live on the box. That process answering "not held"
  // is true, but the waiting run, which names the earlier run, must not go on that answer alone.
  runCase("does not answer for an earlier run while a later run of the session is unfinished on another live controller", async () => {
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome, stateDirectory, runnerInstanceId } =
      await runWarmTurn("LATER", "succeeds without keeping the session");
    try {
      expect(outcome).toBe("succeeded");
      await expect.poll(() => readNativeSessionIdleWork(), { timeout: 30_000 }).toBe("none");
      const [earlier] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      // The later run: same session and provider session, started after the earlier one, still running, owned by
      // another controller whose process is alive (this process's pid, start time and host under another boot id).
      const later = randomUUID(), laterController = randomUUID();
      await db.insert(heartbeatRuns).values({ id: later, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
        status: "running", invocationSource: "assignment", nativeSessionId: execution.session.normalizedSessionId,
        runnerProfileJson: { nativeExecutionInput: { ...execution, binding: { ...execution.binding, runId: later } } } });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: later, phase: "observed",
        controllerBootId: laterController, controllerPid: earlier!.controllerPid, controllerHostHash: earlier!.controllerHostHash,
        controllerProcessStartedAt: earlier!.controllerProcessStartedAt, controllerGeneration: 1,
        leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 60_000) });
      expect(stateDirectory).toContain(join(runId, "session"));
      const unanswered = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution, boundMs: 3_000 });
      const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
      const whileLaterRuns = describeWait(await view.at(new Date()));
      // The base ends this same wait by time (idle timeout + 2 min) with no proof of where the session lives.
      const endedByTime = describeWait(await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS + 2 * 60_000 + 1_000)));
      await view.restore();
      // Once the later run has finished and its controller recorded its close, the earlier run is answered.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, later));
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null,
        failureDetail: { warmSessionClosed: { controllerBootId: laterController, at: new Date().toISOString() } } })
        .where(eq(nativeRunFinalizations.runId, later));
      const answered = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution });
      const view2 = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
      const afterAnswer = describeWait(await view2.at(new Date()));
      await view2.restore();
      console.log(`OBSERVED later run unfinished elsewhere: ${JSON.stringify({ answerWhileLaterRuns: unanswered,
        waiterCheckWhileLaterRuns: whileLaterRuns, waiterCheckPastTheTimeBound: endedByTime, answerOnceLaterRunEnded: answered,
        waiterCheckAfterAnswer: afterAnswer })}`);
      expect(unanswered).toBeNull();
      expect(whileLaterRuns).toMatchObject({ waiting: true });
      // Ended by time while the later run still runs.
      expect(endedByTime).toEqual({ waiting: false, error: null });
      expect(answered).toMatchObject({ controllerBootId: currentControllerBootId(), notHeld: true });
      expect(afterAnswer).toEqual({ waiting: false, error: null });
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);

  runCase("counts a closing predecessor as held until its close settles", async () => {
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome, runnerInstanceId } =
      await runWarmTurn("CLOSING", "succeeds");
    try {
      expect(outcome).toBe("succeeded");
      const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
      try {
        await markClosing(db, companyId, runId, view.foreign);
        const whileClosing = describeWait(await view.at(new Date()));
        await settleClosingRecord(db, companyId, runId, view.foreign);
        const afterClose = describeWait(await view.at(new Date()));
        console.log(`OBSERVED closing predecessor: ${JSON.stringify({ whileClosing, afterClose })}`);
        expect(whileClosing).toMatchObject({ waiting: true });
        expect(afterClose).toEqual({ waiting: false, error: null });
      } finally {
        await view.restore();
      }
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);

  runCase("clears a closing warm owner and answers its waiter on a quarantined failed warm attachment", async () => {
    const first = await runWarmTurn("ATTACH_FAILED", "succeeds");
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome } = first;
    try {
      expect(outcome).toBe("succeeded");
      expect(idleWarmNativeSessionOwners().filter(owner => owner.runId === runId)).toHaveLength(1);
      // The next run attaches to the real warm session through the real Runner, then its control-plane admission is
      // refused (the run row's persisted contract binding no longer matches). The runtime quarantines the exact
      // retained session and runs the real provider cleanup before the attachment returns its failure.
      const attached = await runWarmTurn("ATTACH_FAILED_NEXT", "succeeds", { existing: first, tamperAdmission: true });
      expect(attached.outcome).toBe("native_open_run_not_authorized");
      const answer = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution, boundMs: 8_000 });
      const [row] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId));
      console.log(`OBSERVED quarantined failed attachment: ${JSON.stringify({ outcome: attached.outcome,
        answerToTheWait: answer, closing: (row?.detail as Record<string, unknown> | null)?.warmSessionClosing ?? null })}`);
      expect(answer).toMatchObject({ controllerBootId: currentControllerBootId(), notHeld: true });
      expect((row?.detail as Record<string, unknown> | null)?.warmSessionClosing).toBeUndefined();
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);

  runCase("gives a waiter behind a stale closing marker a finite disposition", async () => {
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome, runnerInstanceId } =
      await runWarmTurn("STALE_CLOSING", "succeeds");
    try {
      expect(outcome).toBe("succeeded");
      const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
      try {
        await markClosing(db, companyId, runId, view.foreign);
        const whileClosing = describeWait(await view.at(new Date()));
        const pastBound = describeWait(await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS + 2 * 60_000 + 1_000)));
        console.log(`OBSERVED stale closing marker: ${JSON.stringify({ whileClosing, pastBound })}`);
        expect(whileClosing).toMatchObject({ waiting: true });
        expect(pastBound).toEqual({ waiting: false, error: null });
      } finally {
        await view.restore();
        await db.update(nativeRunFinalizations).set({
          failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) - 'warmSessionClosing'`,
        }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      }
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);

  runCase("keeps waiting while the predecessor's controller still holds the session warm", async () => {
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome, runnerInstanceId } =
      await runWarmTurn("HELD", "succeeds");
    try {
      expect(outcome).toBe("succeeded");
      expect(idleWarmNativeSessionOwners().filter(owner => owner.runId === runId)).toHaveLength(1);
      const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution, runnerInstanceId);
      try {
        const now = new Date();
        const first = await view.at(now);
        const nearIdleBound = await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS - 1_000));
        const pastBound = await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS + 2 * 60_000 + 1_000));
        console.log(`OBSERVED held predecessor: ${JSON.stringify({ outcome, firstCheck: describeWait(first),
          checkOneSecondBeforeIdleTimeout: describeWait(nearIdleBound), checkPastBound: describeWait(pastBound) })}`);
        expect(first).toBeInstanceOf(NativeControllerRecoveryWaitingError);
        expect((first as NativeControllerRecoveryWaitingError).retryAt.getTime()).toBeLessThanOrEqual(now.getTime() + 5_000);
        expect((first as NativeControllerRecoveryWaitingError).owner).toMatchObject({ runId });
        expect(nearIdleBound).toBeInstanceOf(NativeControllerRecoveryWaitingError);
        expect(pastBound).toBeNull();
      } finally {
        await view.restore();
      }
      // Asked, the controller hands the held session over through its real close: the first record is that close,
      // never an answer that it holds nothing.
      const answer = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution });
      // Asked again once the session is closed (a repeated hint): the controller now holds nothing, but its answer
      // never replaces the real close's record (checked for 3 s).
      await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution, boundMs: 0 });
      let afterRepeat: unknown = answer;
      for (const until = Date.now() + 3_000; Date.now() < until;) {
        const [row] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
          .where(eq(nativeRunFinalizations.runId, runId));
        afterRepeat = (row?.detail as Record<string, unknown> | null)?.warmSessionClosed ?? null;
        if (JSON.stringify(afterRepeat) !== JSON.stringify(answer)) break;
        await new Promise(resolve => setTimeout(resolve, 50));
      }
      console.log(`OBSERVED held predecessor, asked: ${JSON.stringify({ firstRecord: answer, afterARepeatedAsk: afterRepeat })}`);
      expect(answer).toMatchObject({ controllerBootId: currentControllerBootId() });
      expect(answer).not.toHaveProperty("notHeld");
      expect(afterRepeat).toEqual(answer);
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);
});
