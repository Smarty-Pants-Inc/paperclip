import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { authUsers, companyMemberships, agents, companies, completionContracts, createDb, environments, environmentLeases,
  heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as githubLaunchers from "../heartbeat-github-launchers.js";
import * as executionTargets from "../environment-execution-target.js";
import * as workspaceSync from "./native-workspace-sync.js";
import * as workspacePreparation from "../heartbeat/workspace-preparation.js";
import { environmentRuntimeService, classifyEnvironmentCapabilities } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { dueHandedBackResumeAfterRetirement, handBackFailedResumePreparation, RESUME_PREPARATION_RETIREMENT_BOUND_MS } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { failedOnlyOnControllerLease } from "../continuation-cause.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { deferNativeControllerRecovery, deferNativeRunForBusyAgentDirectory, NativeControllerRecoveryWaitingError, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { waitForWarmPredecessorOfSameRunRetry } from "./remote-warm-session-recovery.js";
import { predecessorWarmOwner } from "./native-restart-recovery.js";
import { noteConversationSource } from "./conversation-copies.fork.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { logger } from "../../middleware/logger.js";

// A same-run retry (the run's own coordinator lease, taken by a resume claim) whose preparation fails before any
// provider work, on a remote workspace the run keeps. The failure path took the run's own resume lease for another
// owner's workspace hold and returned: the run stayed running, leased for 20 minutes, and nothing retried it.
describe("a same-run retry whose preparation fails before provider work", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-resume-hand-back-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  async function waitingRetry() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Resume hand-back", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: "in_progress", assigneeAgentId: agentId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand" }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue.title, description: null, prompt: "Answer the next message.", workMode: "standard" },
      workspace: { cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 3_600_000 } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.insert(environmentLeases).values({ id: native.environmentLeaseId, environmentId: environment.id, companyId,
      issueId, heartbeatRunId: runId, status: "active", leasePolicy: "reuse_by_environment", provider: "daytona", providerLeaseId: "kept-sandbox",
      metadata: { driver: "sandbox", agentId, remoteCwd: "/workspace" } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution,
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v1", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), workspaceId: runId, leaseId: native.environmentLeaseId,
        providerLeaseId: "kept-sandbox", remoteCwd: "/workspace" } } }).where(eq(heartbeatRuns.id, runId));
    // The run's previous try waited, and its re-check is due: a same-run retry, before any provider work.
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "native_controller_recovery_waiting_for_owner",
      failureDetail: { originalFailureCode: "native_controller_recovery_waiting_for_owner", recoveryMode: "bootstrap_retry",
        providerSessionEstablished: false, providerEventsExist: false }, recoveryState: "resuming_session" });
    return { companyId, agentId, issueId, runId, environment };
  }

  /** Drives the run's same-run retry with a sandbox it keeps; `failPreparation` is the preparation step that fails. */
  async function retryWith(environment: { id: string }, failPreparation: () => Promise<never>,
    body: (heartbeat: ReturnType<typeof heartbeatService>) => Promise<void>) {
    const launchers = vi.spyOn(githubLaunchers, "prepareHeartbeatGitHubLaunchers").mockResolvedValue({ env: {}, cleanupLocation: null });
    const transport = vi.spyOn(executionTargets, "resolveEnvironmentExecutionTransport").mockResolvedValue(null);
    const target = vi.spyOn(executionTargets, "resolveEnvironmentExecutionTarget").mockResolvedValue({
      kind: "remote", transport: "sandbox", providerKey: "daytona", remoteCwd: "/workspace", environmentId: environment.id,
      sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "kept-sandbox" },
      runner: { execute: async () => ({ exitCode: 0, signal: null, pid: 123, startedAt: new Date().toISOString(), timedOut: false, stderr: "", stdout: "" }) },
    } as never);
    const localCwd = vi.spyOn(workspaceSync, "readNativeWorkspaceSyncLocalCwd").mockResolvedValue(home.home);
    const sync = vi.spyOn(workspaceSync, "prepareNativeWorkspaceSync").mockResolvedValue(null);
    const prepare = vi.spyOn(workspacePreparation, "prepareHeartbeatWorkspace").mockImplementation(failPreparation);
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox",
      acquireRunLease: async () => { throw new Error("the retry keeps its sandbox"); },
      resumeRunLease: async () => ({ providerLeaseId: "kept-sandbox" }),
      releaseRunLease: async () => null,
      resolveCapabilities: async () => classifyEnvironmentCapabilities({}),
      realizeWorkspace: async () => ({ cwd: home.home }) }] });
    const heartbeat = heartbeatService(db, { environmentRuntime: runtime,
      nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); } });
    try {
      await body(heartbeat);
    } finally {
      await heartbeat.drainActiveRunExecutions();
      launchers.mockRestore(); transport.mockRestore(); target.mockRestore(); localCwd.mockRestore(); sync.mockRestore(); prepare.mockRestore();
    }
  }

  it.each([false, true])("hands the run back to its same-run retry instead of leaving it leased and silent (source noted: %s)", async noted => {
    const { companyId, agentId, issueId, runId, environment } = await waitingRetry();
    const [prior] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: randomUUID(), runtimeMode: "native", driverKind: "pi_rpc", status: "succeeded",
      createdAt: new Date(Date.now() - 60_000), startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 50_000) }).returning();
    // The step that failed on the holder tonight was its agent-files copy; any failure before provider work is the same.
    const failedPreparations: string[] = [];
    const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
    await retryWith(environment, async () => {
      failedPreparations.push(runId);
      if (noted && failedPreparations.length === 1) await noteConversationSource(db, prior!, runId);
      throw new Error("agent_files_copy_insert_failed");
    }, async heartbeat => {
      heartbeat.scheduleNativeSessionResumeDispatch(runId, new Date());
      await expect.poll(() => failedPreparations.length, { timeout: 15_000 }).toBe(1);
      await expect.poll(async () => (await readOwner()).phase, { timeout: 15_000 }).toBe("retryable_failure");
      const owner = await readOwner();
      // The retry is due again within seconds, on whichever controller claims it, and nothing holds its lease.
      expect(owner).toMatchObject({ phase: "retryable_failure", leaseOwner: null, resultId: null });
      expect(owner.nextAttemptAt!.getTime()).toBeLessThanOrEqual(Date.now() + 10_000);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run.status).toBe("running");
      const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "lifecycle")));
      expect(events.filter(event => (event.payload as Record<string, unknown> | null)?.retryReasonCode === "resume_preparation_failed"))
        .toHaveLength(1);
      // Bounded: after the last hand-back the next failure ends the run the ordinary way, never leased and silent.
      await expect.poll(async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0].status,
        { timeout: 45_000, interval: 250 }).not.toBe("running");
      expect(failedPreparations.length).toBe(4);
      expect((await readOwner()).leaseOwner).toBeNull();
      // Every try failed before the dispatch gate, so the failure is not about the task's session: its continuation
      // keeps the session (the continuity tests cover what follows from this).
      const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(failed.contextSnapshot).toMatchObject({ resumePreparationExhausted: true });
      const note = failed.contextSnapshot?.paperclipConversationSource as Record<string, string> | undefined;
      if (noted) expect(Date.parse(note![runId]!)).toBe(+prior!.startedAt!);
      else expect(note).toBeUndefined();
      expect(failedOnlyOnControllerLease(failed)).toBe(true);
    });
  }, 90_000);

  // The scheduled dispatch is the due-time trigger for the retry it was armed for. Node timers may fire before
  // Date.now() reaches their due time (seen: 1 ms early under load); the claim then found the retry not yet due, and
  // nothing re-armed it, so the run stayed running with no retry. The timer here fires 500 ms early.
  it("claims a scheduled retry whose timer fires before its due time", async () => {
    const { runId, environment } = await waitingRetry();
    const dueAt = new Date(Date.now() + 2_000);
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: dueAt }).where(eq(nativeRunFinalizations.runId, runId));
    const failedPreparations: string[] = [];
    await retryWith(environment, async () => {
      failedPreparations.push(runId);
      throw new Error("agent_files_copy_insert_failed");
    }, async heartbeat => {
      const realSetTimeout = globalThis.setTimeout;
      const early = vi.spyOn(globalThis, "setTimeout").mockImplementation(((callback: () => void, ms?: number) =>
        realSetTimeout(callback, Math.max(0, (ms ?? 0) - 500))) as never);
      try {
        heartbeat.scheduleNativeSessionResumeDispatch(runId, dueAt);
      } finally {
        early.mockRestore();
      }
      await expect.poll(() => failedPreparations.length, { timeout: 10_000 }).toBeGreaterThanOrEqual(1);
    });
  }, 60_000);

  // Runtime selection re-takes the predecessor's Runner process identity for a warm follow-up before the dispatch
  // gate, so a preparation that fails after it leaves that identity on the run; the failing step here writes it as
  // selection does. Every retry path skips a run with a process identity: handed back with it, the run would stay
  // running with nothing to take it again. An inherited identity is cleared and the run is retried; an identity
  // of a process this attempt started itself is not handed back (the run waits for its lease, as before).
  it.each([
    { identity: "inherited from the predecessor", inherited: true },
    { identity: "of a process this attempt started", inherited: false },
  ])("hands back a run whose preparation failed after selection took a process identity $identity only when it is inherited", async ({ inherited }) => {
    const { runId, environment } = await waitingRetry();
    const predecessorRunId = randomUUID();
    const failedPreparations: string[] = [];
    const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
    const readRun = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    await retryWith(environment, async () => {
      failedPreparations.push(runId);
      if (failedPreparations.length === 1) {
        const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await db.update(heartbeatRuns).set({ processPid: 4242, processGroupId: 4242, processStartedAt: new Date(Date.now() - 60_000),
          runnerProfileJson: { ...current!.runnerProfileJson, ...(inherited ? { inheritedProcessIdentityRunId: predecessorRunId } : {}) } })
          .where(eq(heartbeatRuns.id, runId));
      }
      throw new Error("native_workspace_sync_failed");
    }, async heartbeat => {
      heartbeat.scheduleNativeSessionResumeDispatch(runId, new Date());
      await expect.poll(() => failedPreparations.length, { timeout: 15_000 }).toBe(1);
      if (inherited) {
        // Retried again, so nothing left the run unclaimable.
        await expect.poll(() => failedPreparations.length, { timeout: 20_000, interval: 250 }).toBeGreaterThanOrEqual(2);
        expect(await readRun()).toMatchObject({ processPid: null, processGroupId: null, processStartedAt: null });
      } else {
        await expect.poll(async () => (await readOwner()).leaseOwner, { timeout: 10_000 }).not.toBeNull();
        // Past the 5 s a hand-back would be due: it was never handed back, and keeps its own process identity.
        await new Promise(resolve => setTimeout(resolve, 7_000));
        const handBacks = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
          .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "lifecycle")));
        expect(handBacks.filter(event => (event.payload as Record<string, unknown> | null)?.retryReasonCode === "resume_preparation_failed"))
          .toEqual([]);
        expect(await readOwner()).toMatchObject({ phase: "observed" });
        expect(await readRun()).toMatchObject({ status: "running", processPid: 4242 });
      }
    });
  }, 90_000);

  // A failed attempt that held its warm predecessor's agent directory retires that predecessor in its own cleanup,
  // which can take minutes. Claimed before then, its handed-back retry meets that reservation
  // (native_session_supervisor_busy) and spends its bounded hand-backs on its own cleanup. So the retry is due only
  // at the retirement bound until the attempt confirms the retirement. It also keeps the warm owner it waited on,
  // which the owner's checkpoint fence checks to admit it as that owner's successor.
  it("keeps a handed-back retry unclaimable until its attempt confirms the predecessor's retirement, and keeps whom it waited on", async () => {
    const { companyId, runId } = await waitingRetry();
    const leaseOwner = `resume:${randomUUID()}`, waitingForOwner = { runId: randomUUID(), controllerBootId: randomUUID() };
    const claimBootId = randomUUID();
    await db.update(nativeRunFinalizations).set({ phase: "observed", leaseOwner, leaseExpiresAt: new Date(Date.now() + 20 * 60_000),
      controllerBootId: claimBootId,
      nextAttemptAt: null, recoveryHistory: [{ disposition: "same_run_resume", at: new Date().toISOString(), controllerBootId: claimBootId,
        evidence: { recoveryMode: "bootstrap_retry", providerSessionEstablished: false,
          waitingForOwner: { ...waitingForOwner, since: new Date(Date.now() - 30_000).toISOString() } } }] })
      .where(eq(nativeRunFinalizations.runId, runId));
    const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
    expect(await handBackFailedResumePreparation({ db, companyId, runId, leaseOwner, attempt: 0,
      failure: describeReattachPreparationFailure(new Error("agent_files_copy_insert_failed"), "instructions"),
      nextAttemptAt: new Date(Date.now() + RESUME_PREPARATION_RETIREMENT_BOUND_MS) })).toMatchObject({ outcome: "handed_back" });
    expect((await readOwner()).failureDetail).toMatchObject({ waitingForOwner: { runId: waitingForOwner.runId,
      controllerBootId: waitingForOwner.controllerBootId } });
    // A controller's sweep a minute later does not take it: the retirement may still run.
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper", runIds: [runId],
      now: new Date(Date.now() + 60_000) })).toEqual([]);
    // The attempt confirmed the retirement: the retry is due within seconds, and is taken.
    expect(await dueHandedBackResumeAfterRetirement(db, { companyId, runId, nextAttemptAt: new Date(Date.now() + 5_000) })).toBe(true);
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper", runIds: [runId],
      now: new Date(Date.now() + 6_000) })).toHaveLength(1);
    // Once taken, a late confirmation changes nothing.
    expect(await dueHandedBackResumeAfterRetirement(db, { companyId, runId, nextAttemptAt: new Date() })).toBe(false);
  }, 60_000);

  // A warm follow-up of the session whose failed preparation was handed back to its same-run retry, while the
  // session's last turn is held warm by a live controller (this process's identity under another boot).
  async function handedBackWarmFollowUp() {
    const { companyId, agentId, issueId, runId } = await waitingRetry();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const profile = run!.runnerProfileJson as Record<string, unknown>;
    const execution = profile.nativeExecutionInput as NativeExecutionInputV1;
    const checkpoint = { providerSessionId: "provider-session-a" };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, sessionCheckpoint: checkpoint } }).where(eq(heartbeatRuns.id, runId));
    // The predecessor: the session's last turn, finished a minute ago and held warm by a live controller (this process's
    // identity under another boot, so its liveness proof answers alive).
    const owner = await currentControllerProcess();
    const predecessorId = randomUUID(), ownerBootId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: predecessorId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, issueId, nativeSessionId: run!.nativeSessionId, contextSnapshot: { issueId }, invocationSource: "on_demand",
      createdAt: new Date(Date.now() - 300_000), startedAt: new Date(Date.now() - 299_000), finishedAt: new Date(Date.now() - 60_000),
      runnerProfileJson: { nativeExecutionInput: profile.nativeExecutionInput, sessionCheckpoint: checkpoint } });
    await db.insert(nativeRunFinalizations).values({ runId: predecessorId, companyId, issueId, phase: "committed",
      controllerBootId: ownerBootId, controllerPid: owner.pid, controllerHostHash: owner.hostHash,
      controllerProcessStartedAt: owner.processStartedAt ? new Date(owner.processStartedAt) : null });
    // The hand-back of its failed preparation.
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", failureCode: "resume_preparation_failed",
      failureDetail: { originalFailureCode: "resume_preparation_failed", recoveryMode: "bootstrap_retry", providerSessionEstablished: false,
        providerEventsExist: false }, leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.runId, runId));
    const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
    const waitedOn = { runId: predecessorId, controllerBootId: ownerBootId };
    return { companyId, agentId, issueId, runId, run: run!, checkpoint, execution, predecessorId, readOwner, waitedOn };
  }

  // A handed-back warm bootstrap retry that carries its predecessor's session (a checkpoint with the provider's
  // session, no provider event yet) meets that predecessor's live warm owner. It stays with the same-run dispatcher
  // (restart recovery leaves its code alone, so a restart-only route left it with no dispatcher at all). Exactly one
  // claimant takes it, and its attempt waits on the owner like every run of the session: the wait is recorded and the
  // owner asked to hand over, the wait is never due past the hand-over bound, at that bound the run ends with the
  // session kept, and once the owner has exited nothing waits.
  it("keeps a handed-back warm bootstrap retry with the same-run dispatcher, waits on its predecessor's owner, and ends the wait at the bound", async () => {
    const { companyId, agentId, issueId, runId, run, checkpoint, execution, predecessorId, readOwner, waitedOn } = await handedBackWarmFollowUp();

    // Two sweeps at once: exactly one claims it, and neither routes it away.
    const sweeps = await Promise.all([1, 2].map(n => claimNativeSessionResumptions({ db, runnerInstanceId: `sweeper-${n}`, runIds: [runId] })));
    const claims = sweeps.flat();
    expect(claims).toHaveLength(1);
    expect(((await readOwner()).failureDetail as Record<string, unknown> | null)?.restartOnlyRouting).toBeUndefined();
    // A busy agent directory defers that attempt before its owner check. The deferral stays with the same-run
    // dispatcher: when due it is claimed again, not routed to restart recovery (which leaves it alone).
    expect(await deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner: claims[0]!.leaseOwner,
      retryAt: new Date(Date.now() + 30_000), maxDeferrals: 5 })).toBe("deferred");
    const busy = await readOwner();
    expect(busy.failureDetail).toMatchObject({ recoveryMode: "same_session_resume", providerSessionEstablished: false, fromSameRunClaim: true });
    const [reclaim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-busy", runIds: [runId],
      now: new Date(busy.nextAttemptAt!.getTime() + 1) });
    expect(reclaim, "the busy attempt's retry, claimed again").toBeDefined();
    // Its attempt waits on the live owner before anything else, and the wait is recorded with whom it waits on.
    const attemptWait = (leaseOwner: string) => waitForWarmPredecessorOfSameRunRetry({ db, execution, leaseOwner });
    const waiting = await attemptWait(reclaim!.leaseOwner).then(() => null, (error: unknown) => error);
    expect(waiting).toBeInstanceOf(NativeControllerRecoveryWaitingError);
    expect((waiting as NativeControllerRecoveryWaitingError).owner).toEqual(waitedOn);
    // A failed read decides nothing and strands nothing on the claim: the attempt goes on to the session's own owner checks.
    const failingDb = new Proxy(db, { get: (target, key) => key === "select"
      ? () => { throw new Error("Connection terminated unexpectedly"); } : Reflect.get(target, key) }) as typeof db;
    await expect(waitForWarmPredecessorOfSameRunRetry({ db: failingDb, execution, leaseOwner: reclaim!.leaseOwner })).resolves.toBeUndefined();
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, leaseOwner: reclaim!.leaseOwner,
      retryAt: (waiting as NativeControllerRecoveryWaitingError).retryAt, waitingForOwner: waitedOn });
    const recorded = await readOwner();
    const since = Date.parse(String(((recorded.failureDetail as Record<string, unknown>).waitingForOwner as Record<string, unknown>).since));
    expect(recorded).toMatchObject({ phase: "retryable_failure", failureCode: "native_controller_recovery_waiting_for_owner", leaseOwner: null });
    // Never due past the hand-over bound.
    expect(recorded.nextAttemptAt!.getTime()).toBeLessThanOrEqual(since + WARM_OWNER_HANDOVER_TIMEOUT_MS);

    // Re-checks walk to the bound, never past it. One just before the bound is due exactly at the bound, not a re-check
    // later, also when another writer (restart recovery's own ownership wait) appended to the history after the claim.
    const nearBoundSince = Date.now() - WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_500;
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000), failureDetail: {
      ...(recorded.failureDetail as Record<string, unknown>), waitingForOwner: { ...waitedOn, since: new Date(nearBoundSince).toISOString() } } })
      .where(eq(nativeRunFinalizations.runId, runId));
    const [nearClaim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-3", runIds: [runId] });
    expect(nearClaim).toBeDefined();
    const claimedRow = await readOwner();
    await db.update(nativeRunFinalizations).set({ recoveryHistory: [...claimedRow.recoveryHistory,
      { disposition: "awaiting_evidence", reason: "controller_alive", at: new Date().toISOString(), controllerBootId: randomUUID(),
        controllerGeneration: claimedRow.controllerGeneration }] })
      .where(eq(nativeRunFinalizations.runId, runId));
    const nearWait = await attemptWait(nearClaim!.leaseOwner).then(() => null, (error: unknown) => error) as NativeControllerRecoveryWaitingError;
    expect(nearWait).toBeInstanceOf(NativeControllerRecoveryWaitingError);
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, leaseOwner: nearClaim!.leaseOwner,
      retryAt: nearWait.retryAt, waitingForOwner: nearWait.owner });
    expect((await readOwner()).nextAttemptAt!.getTime()).toBe(nearBoundSince + WARM_OWNER_HANDOVER_TIMEOUT_MS);

    // At the bound (the owner still alive): the claim due then ends the run before any provider turn, session kept.
    const boundClaim = await vi.waitFor(async () => {
      const [claim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-4", runIds: [runId] });
      expect(claim).toBeDefined();
      return claim!;
    }, { timeout: 10_000, interval: 200 });
    const boundWait = await attemptWait(boundClaim.leaseOwner).then(() => null, (error: unknown) => error) as NativeControllerRecoveryWaitingError;
    await expect(deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, leaseOwner: boundClaim.leaseOwner,
      retryAt: boundWait.retryAt, waitingForOwner: boundWait.owner })).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    expect(await readOwner()).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout", nextAttemptAt: null });

    // Once the owner's controller has exited, a run of the session has nothing to wait on.
    expect(await predecessorWarmOwner(db, run!, checkpoint.providerSessionId, new Date())).toMatchObject(waitedOn);
    await db.update(nativeRunFinalizations).set({ controllerPid: 2_000_000_077, controllerProcessStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(nativeRunFinalizations.runId, predecessorId));
    expect(await predecessorWarmOwner(db, run!, checkpoint.providerSessionId, new Date())).toBeNull();
  }, 60_000);

  // A timed same-run dispatch that finds its handed-back run ineligible defers it 30 s. That deferral says which check
  // refused the run, so a retry that does not come when it was due can be traced.
  it("names the check that refused a handed-back run when its timed dispatch defers it", async () => {
    const { agentId, runId } = await waitingRetry();
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", failureCode: "resume_preparation_failed",
      failureDetail: { originalFailureCode: "resume_preparation_failed", recoveryMode: "bootstrap_retry", providerSessionEstablished: false },
      leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.runId, runId));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    const warned = vi.spyOn(logger, "warn");
    try {
      const before = Date.now();
      expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "dispatcher", runIds: [runId] })).toEqual([]);
      const [deferred] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(deferred!.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 29_000);
      expect(warned.mock.calls.filter(([fields]) => (fields as { runId?: unknown })?.runId === runId)
        .map(([fields]) => (fields as { check?: unknown }).check)).toEqual(["agent_not_invokable"]);
    } finally {
      warned.mockRestore();
    }
  }, 60_000);

  // An attempt that holds a same-run claim made after an owner wait, and leaves before provider work, keeps that wait:
  // the same owner and the same clock, read from its own claim even after restart recovery appended an entry of its own.
  // Its retry is never due past the wait's bound. Both exits: a failed preparation handed back, and a busy agent directory.
  async function claimedAfterOwnerWait(waitedMs: number) {
    const { companyId, runId } = await waitingRetry();
    const leaseOwner = `host:resume:${randomUUID()}`, claimBootId = randomUUID();
    const waitingForOwner = { runId: randomUUID(), controllerBootId: randomUUID(), since: new Date(Date.now() - waitedMs).toISOString() };
    await db.update(nativeRunFinalizations).set({ phase: "observed", leaseOwner, leaseExpiresAt: new Date(Date.now() + 20 * 60_000),
      controllerBootId: claimBootId, nextAttemptAt: null, failureCode: null, failureDetail: null, recoveryHistory: [
        { disposition: "same_run_resume", at: new Date().toISOString(), controllerBootId: claimBootId,
          evidence: { recoveryMode: "bootstrap_retry", providerSessionEstablished: false, waitingForOwner } },
        { disposition: "awaiting_evidence", reason: "controller_alive", at: new Date().toISOString(), controllerBootId: randomUUID() },
      ] }).where(eq(nativeRunFinalizations.runId, runId));
    // The run carries its predecessor's provider session, as a warm follow-up does.
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...current!.runnerProfileJson,
      sessionCheckpoint: { providerSessionId: "provider-session-a" } } }).where(eq(heartbeatRuns.id, runId));
    const readOwner = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
    return { companyId, runId, leaseOwner, waitingForOwner, readOwner, bound: Date.parse(waitingForOwner.since) + WARM_OWNER_HANDOVER_TIMEOUT_MS };
  }

  // A claim that waited on no named owner carries nothing back: the run's own checkpoint keeps deciding its mode.
  it("keeps the run's own recovery mode when a busy agent directory defers a claim that waited on no owner", async () => {
    const { companyId, runId, leaseOwner, readOwner } = await claimedAfterOwnerWait(60_000);
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const history = owner!.recoveryHistory as Array<Record<string, unknown>>;
    await db.update(nativeRunFinalizations).set({ recoveryHistory: [{ ...history[0], evidence: { recoveryMode: "bootstrap_retry",
      providerSessionEstablished: false } }, history[1]] }).where(eq(nativeRunFinalizations.runId, runId));
    expect(await deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner, retryAt: new Date(Date.now() + 30_000),
      maxDeferrals: 5 })).toBe("deferred");
    const deferred = await readOwner();
    expect(deferred.failureDetail).toMatchObject({ recoveryMode: "same_session_resume", providerSessionEstablished: false, fromSameRunClaim: true });
    expect((deferred.failureDetail as Record<string, unknown>).waitingForOwner).toBeUndefined();
  }, 60_000);

  it("keeps the claim's owner wait and clock when a preparation fails after restart recovery appended its entry", async () => {
    const { companyId, runId, leaseOwner, waitingForOwner, readOwner, bound } = await claimedAfterOwnerWait(WARM_OWNER_HANDOVER_TIMEOUT_MS - 2_000);
    expect(await handBackFailedResumePreparation({ db, companyId, runId, leaseOwner, attempt: 0,
      failure: describeReattachPreparationFailure(new Error("agent_files_copy_insert_failed"), "instructions"),
      nextAttemptAt: new Date(Date.now() + 5_000) })).toMatchObject({ outcome: "handed_back" });
    const handedBack = await readOwner();
    expect(handedBack.failureDetail).toMatchObject({ recoveryMode: "bootstrap_retry", waitingForOwner });
    expect(handedBack.nextAttemptAt!.getTime()).toBe(bound);
    // The next claim carries the same wait, so its attempt waits on the same owner on the same clock.
    const [claim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper", runIds: [runId], now: new Date(bound + 1) });
    expect(claim).toBeDefined();
    const history = (await readOwner()).recoveryHistory as Array<Record<string, unknown>>;
    expect(history.at(-1)).toMatchObject({ disposition: "same_run_resume", evidence: { waitingForOwner } });
  }, 60_000);

  it("keeps the claim's owner wait and clock when a busy agent directory defers the attempt near the bound", async () => {
    const { companyId, runId, leaseOwner, waitingForOwner, readOwner, bound } = await claimedAfterOwnerWait(WARM_OWNER_HANDOVER_TIMEOUT_MS - 10_000);
    let dueAt: Date | undefined;
    expect(await deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner, retryAt: new Date(Date.now() + 30_000),
      maxDeferrals: 5, onDeferred: due => { dueAt = due; } })).toBe("deferred");
    const deferred = await readOwner();
    expect(deferred.failureDetail).toMatchObject({ recoveryMode: "bootstrap_retry", waitingForOwner });
    expect(deferred.nextAttemptAt!.getTime()).toBe(bound);
    expect(dueAt?.getTime()).toBe(bound);
  }, 60_000);

  // A timed same-run resume dispatch that ends without claiming its run says why, once per run and reason: cleared by
  // a drain before it fired, or fired for a run that is not a resumption candidate (nothing claimed, nothing deferred).
  it("names each silent exit of a timed same-run resume dispatch once", async () => {
    const { runId } = await waitingRetry();
    const heartbeat = heartbeatService(db);
    const warned = vi.spyOn(logger, "warn");
    const reasons = () => warned.mock.calls.filter(([fields]) => (fields as { runId?: unknown })?.runId === runId
      && typeof (fields as { reason?: unknown }).reason === "string").map(([fields]) => (fields as { reason: string }).reason);
    try {
      heartbeat.scheduleNativeSessionResumeDispatch(runId, new Date(Date.now() + 60_000));
      await heartbeat.drainActiveRunExecutions();
      heartbeat.scheduleNativeSessionResumeDispatch(runId, new Date(Date.now() + 60_000));
      await heartbeat.drainActiveRunExecutions();
      expect(reasons()).toEqual(["cleared_by_drain"]);
      // Another attempt holds the run's lease, so it is no resumption candidate when its dispatch fires.
      await db.update(nativeRunFinalizations).set({ phase: "observed", leaseOwner: `other:resume:${randomUUID()}`,
        leaseExpiresAt: new Date(Date.now() + 20 * 60_000), nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      heartbeat.scheduleNativeSessionResumeDispatch(runId, new Date());
      await vi.waitFor(() => expect(reasons()).toEqual(["cleared_by_drain", "not_a_candidate"]), { timeout: 10_000, interval: 50 });
    } finally {
      warned.mockRestore();
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  // A busy agent directory defers an inherited retry past its first provider attempt. It is never routed to restart
  // recovery (which would re-attach to the warm owner's Runner and fail): while the owner is live it waits on it
  // under the claim lock, and once the owner has handed over it is claimed on the same-run path and resumes the same
  // session from its rebound checkpoint.
  it("resumes the same session after a busy agent directory defers an inherited retry past its first provider attempt", async () => {
    const { companyId, agentId, issueId, runId, run, execution, readOwner, waitedOn, predecessorId } = await handedBackWarmFollowUp();
    const rebound = { backendKind: "runner", driverKind: "codex_app_server", sessionId: "provider-session-a",
      providerSessionId: "provider-session-a", cursor: null,
      identity: { runId, sessionId: run.nativeSessionId, companyId, issueId, agentId } };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...(run.runnerProfileJson as Record<string, unknown>), sessionCheckpoint: rebound } })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ attempt: 1 }).where(eq(nativeRunFinalizations.runId, runId));
    const ownerHandsOver = (closed: boolean) => db.update(nativeRunFinalizations).set({ failureDetail: closed
      ? { warmSessionClosed: { controllerBootId: waitedOn.controllerBootId, at: new Date().toISOString() } } : null })
      .where(eq(nativeRunFinalizations.runId, predecessorId));
    // Claimed while the owner had handed over; its attempt meets a busy agent directory before provider work.
    await ownerHandsOver(true);
    const [claim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-1", runIds: [runId] });
    expect(claim).toBeDefined();
    await expect(waitForWarmPredecessorOfSameRunRetry({ db, execution, leaseOwner: claim!.leaseOwner })).resolves.toBeUndefined();
    expect(await deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner: claim!.leaseOwner,
      retryAt: new Date(Date.now() + 30_000), maxDeferrals: 5 })).toBe("deferred");
    const busy = await readOwner();
    // The owner is warm again when the retry is due: it waits on it, and is not routed to restart recovery.
    await ownerHandsOver(false);
    const requests: unknown[] = [];
    const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeWarmOwnerHandover, (event, hints) => {
      if (event === "settled") for (const hint of hints ?? []) requests.push(JSON.parse(hint));
    });
    try {
      expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-2", runIds: [runId],
        now: new Date(busy.nextAttemptAt!.getTime() + 1) })).toEqual([]);
      expect(requests).toEqual([{ ...waitedOn, companyId }]);
    } finally {
      unsubscribe();
    }
    const waiting = await readOwner();
    expect((waiting.failureDetail as Record<string, unknown>).restartOnlyRouting).toBeUndefined();
    expect((waiting.failureDetail as Record<string, unknown>).waitingForOwner).toMatchObject(waitedOn);
    expect(waiting.leaseOwner).toBeNull();
    // The owner hands over: the retry is claimed on the same-run path and keeps its rebound checkpoint.
    await ownerHandsOver(true);
    const [resumed] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-3", runIds: [runId],
      now: new Date(waiting.nextAttemptAt!.getTime() + 1) });
    expect(resumed, "claimed again on the same-run path").toBeDefined();
    const history = (await readOwner()).recoveryHistory as Array<Record<string, unknown>>;
    expect(history.at(-1)).toMatchObject({ disposition: "same_run_resume" });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect((after!.runnerProfileJson as Record<string, unknown>).sessionCheckpoint).toMatchObject(rebound);
    await expect(waitForWarmPredecessorOfSameRunRetry({ db, execution, leaseOwner: resumed!.leaseOwner })).resolves.toBeUndefined();
  }, 60_000);

  // A retry past its first provider attempt that did no provider work of its own (it carries the predecessor's
  // session) meets the predecessor's live warm owner. Its claim defers it under the claim's lock before any lease,
  // keeps when it started waiting, and asks the owner to hand over; at the bound it is claimed, and its attempt's owner
  // wait ends the run before any provider turn with the session kept.
  it("defers an inherited retry past its first provider attempt on a live warm owner before leasing it, and ends the wait at the bound", async () => {
    const { companyId, agentId, issueId, runId, execution, readOwner, waitedOn } = await handedBackWarmFollowUp();
    await db.update(nativeRunFinalizations).set({ attempt: 1 }).where(eq(nativeRunFinalizations.runId, runId));
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-1", runIds: [runId] })).toEqual([]);
    const first = await readOwner();
    expect(first).toMatchObject({ phase: "retryable_failure", leaseOwner: null });
    const wait = (first.failureDetail as Record<string, unknown>).waitingForOwner as Record<string, unknown>;
    expect(wait).toMatchObject(waitedOn);
    const since = Date.parse(String(wait.since));
    expect(first.nextAttemptAt!.getTime()).toBeLessThanOrEqual(since + WARM_OWNER_HANDOVER_TIMEOUT_MS);
    // Due again with the owner still live: deferred again, on the same clock.
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-2", runIds: [runId],
      now: new Date(first.nextAttemptAt!.getTime() + 1) })).toEqual([]);
    const second = await readOwner();
    expect(((second.failureDetail as Record<string, unknown>).waitingForOwner as Record<string, unknown>).since).toBe(wait.since);
    expect(second.leaseOwner).toBeNull();
    // At the bound: claimed, and its attempt's owner wait ends the run, the session kept.
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000), failureDetail: {
      ...(second.failureDetail as Record<string, unknown>), waitingForOwner: { ...waitedOn,
        since: new Date(Date.now() - WARM_OWNER_HANDOVER_TIMEOUT_MS - 1_000).toISOString() } } })
      .where(eq(nativeRunFinalizations.runId, runId));
    const [atBound] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper-3", runIds: [runId] });
    expect(atBound, "claimed at the bound").toBeDefined();
    const boundWait = await waitForWarmPredecessorOfSameRunRetry({ db, execution, leaseOwner: atBound!.leaseOwner })
      .then(() => null, (error: unknown) => error) as NativeControllerRecoveryWaitingError;
    expect(boundWait).toBeInstanceOf(NativeControllerRecoveryWaitingError);
    await expect(deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, leaseOwner: atBound!.leaseOwner,
      retryAt: boundWait.retryAt, waitingForOwner: boundWait.owner })).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    expect(await readOwner()).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout", leaseOwner: null });
  }, 60_000);

  // A busy agent directory at an attempt whose claim carries an owner wait already past its bound does not defer the
  // run again (it would be due at once, at a bound that has passed, up to its deferral limit): the run ends there, as
  // the owner wait itself ends it, before any provider turn with the session kept.
  it("ends the run at the bound when a busy agent directory meets an owner wait already past it", async () => {
    const { companyId, runId, leaseOwner, waitingForOwner, readOwner } = await claimedAfterOwnerWait(WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
    await expect(deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner, retryAt: new Date(Date.now() + 30_000),
      maxDeferrals: 30 })).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    expect(await readOwner()).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout",
      leaseOwner: null, nextAttemptAt: null, failureDetail: expect.objectContaining({ providerSessionEstablished: false,
        waitingForOwner: expect.objectContaining({ runId: waitingForOwner.runId, controllerBootId: waitingForOwner.controllerBootId }) }) });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect((run!.contextSnapshot as Record<string, unknown>).agentDirectoryBusyDeferrals).toBeUndefined();
  }, 60_000);

  // Where the deferral limit and the hand-over bound are reached together, the bound decides: the run ends with the
  // named hand-over timeout (session kept), not an unnamed refusal of a further deferral.
  it("ends the run at the bound, not at the deferral limit, when a busy agent directory reaches both", async () => {
    const { companyId, runId, leaseOwner, readOwner } = await claimedAfterOwnerWait(WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...(run!.contextSnapshot as Record<string, unknown>), agentDirectoryBusyDeferrals: 30 } })
      .where(eq(heartbeatRuns.id, runId));
    await expect(deferNativeRunForBusyAgentDirectory(db, { companyId, runId, leaseOwner, retryAt: new Date(Date.now() + 30_000),
      maxDeferrals: 30 })).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    expect(await readOwner()).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout" });
  }, 60_000);
});
