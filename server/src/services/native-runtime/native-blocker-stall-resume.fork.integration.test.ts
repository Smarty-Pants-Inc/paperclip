import { createHash, randomUUID } from "node:crypto";
import { appendFile, readFile } from "node:fs/promises";
import { and, eq, isNull, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases, issueApprovals, heartbeatRunEvents,
  heartbeatRuns, issueAccessGrants, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { providerTraceStore } from "../provider-trace-store.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerProviderTraceRetentionWork } from "../provider-trace-retention-work.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { authorizationService } from "../authorization.js";
import { preparedRunInteractionDeliveryDenied } from "../agent-interaction-delivery.js";
import { reserveRunBudget } from "../budget-reservations.js";
import { createPostgresRunDispatchAdapter } from "../../modules/run-dispatch/adapters/postgres.js";
import { heartbeatService, shouldAutoCheckoutIssueForWake } from "../heartbeat.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { issueService } from "../issues.js";
import { settleStartupStop } from "../person-stop-before-turn.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { wakeWaitersOfStalledIssues } from "../recovery/blocker-stall-wakeups.js";
import { deferNativeControllerRecovery, deferNativeRunForBusyAgentDirectory, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";

describe("same-run handover for a blocked task's stall notification", () => {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), blocker = randomUUID();
  const member = randomUUID(), action = randomUUID(), coBlocker = randomUUID();
  let savedPrompt: string;
  const owner = { runId: randomUUID(), controllerBootId: randomUUID() };
  const normalizedSessionId = randomUUID(), providerSessionId = randomUUID();
  const checkpoint = { providerSessionId, sessionId: providerSessionId, backendKind: "runner", driverKind: "codex",
    providerIdentity: { kind: "codex" }, activeTurnId: null, cursor: null };
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  let db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>;
  let runId: string, requestId: string, unblock!: () => void;

  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-blocker-stall-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: member, name: "Owner", email: `${member}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Waiting", issuePrefix: randomUUID().slice(0, 8), defaultResponsibleUserId: member });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: member, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Waiter", status: "idle", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home, lifecycleMode: "warm" } });
    await db.insert(issues).values([issueId, blocker].map(id => ({ id, companyId, title: id, status: "blocked",
      assigneeAgentId: id === issueId ? agentId : null, responsibleUserId: member,
      workspaceSelection: { version: 1 as const, source: "explicit" as const, selection: { kind: "task_directory" as const } } })));
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, blocker));
    await db.insert(issueAccessGrants).values({ issueId: blocker, subjectType: "agent", subjectId: agentId, source: "explicit" });
    await db.insert(issues).values({ id: coBlocker, companyId, title: "Private second dependency", status: "todo",
      visibility: "private", responsibleUserId: member });
    await db.insert(issueAccessGrants).values({ issueId: coBlocker, subjectType: "agent", subjectId: agentId, source: "explicit" });
    await db.insert(issueRelations).values([blocker, coBlocker].map(id => ({ companyId, issueId: id, relatedIssueId: issueId, type: "blocks" as const })));
    await db.insert(issueRecoveryActions).values({ id: action, companyId, sourceIssueId: blocker, kind: "run_recovery",
      status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_session_retry_exhausted",
      fingerprint: "stall", nextAction: "Retry", resolvedAt: new Date() });
    // Let the real sweep enqueue and claim the wake. Hold preparation before any external dispatch.
    const gate = new Promise<void>(resolve => { unblock = resolve; });
    heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async id => {
      runId = id;
      await gate;
      throw new Error("End of isolated admission fixture");
    } });
    const result = await wakeWaitersOfStalledIssues(db, (id, wake) => heartbeat.wakeup(id, wake), { companyId });
    expect(result).toMatchObject({ woken: 1, failed: 0 });
    await heartbeat.resumeQueuedRuns();
    await vi.waitFor(() => expect(runId).toBeTruthy(), { timeout: 10_000 });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    requestId = run!.wakeupRequestId!;
    savedPrompt = renderPaperclipWakePrompt({ ...run!.contextSnapshot, reason: run!.contextSnapshot?.wakeReason });
    expect(savedPrompt).toContain("Private second dependency");
    expect(savedPrompt).toContain(blocker);
    // The saved prompt outlives the edge. Looking up today's relations would miss this title.
    await db.delete(issueRelations).where(eq(issueRelations.issueId, coBlocker));
    expect(run).toMatchObject({ status: "running", contextSnapshot: { wakeReason: "issue_blocker_stalled",
      blockerStall: { stalledIssueId: blocker, stalledIssueTitle: blocker, recoveryAction: { id: action } }, dependencyBlockedInteraction: true } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))
      .toMatchObject([{ runId, status: "claimed", requestedByActorType: "system" }]);
  }, 60_000);
  afterAll(async () => {
    unblock?.();
    await heartbeat?.drainActiveRunExecutions();
    await temporary?.cleanup();
    home?.cleanup();
    vi.unstubAllEnvs();
  });

  // Only the inherited selection is seeded. The real owner-wait writer and due worker
  // run inside a rollback-only branch of the same admission, not on a second wake.
  async function withWaiter(check: (tx: Db) => Promise<void>, commit = false) {
    const rollback = new Error("end branch");
    try {
      await db.transaction(async branch => {
        const tx = branch as unknown as Db;
        const identity = { companyId, issueId, agentId, sessionId: normalizedSessionId };
        const nativeExecutionInput = { schema: "paperclip.native-execution-input.v1", task: { prompt: savedPrompt }, session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } } };
        const prior = new Date(Date.now() - 60_000);
        await tx.insert(heartbeatRuns).values({ companyId, agentId, issueId, id: owner.runId, invocationSource: "assignment",
          nativeIssueId: issueId, nativeSessionId: normalizedSessionId, runtimeMode: "native", status: "succeeded", createdAt: prior, finishedAt: prior,
          runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: { ...checkpoint, identity: { ...identity, runId: owner.runId } } } });
        await tx.insert(nativeRunFinalizations).values({ companyId, issueId, ...owner, phase: "committed" });
        // The budget gate can have admitted this attempt before the native handover.
        // That is not evidence that a Runner started or that a provider accepted work.
        await tx.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
          usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } },
          runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: { ...checkpoint, identity: { ...identity, runId } } } })
          .where(eq(heartbeatRuns.id, runId));
        await tx.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
        await deferNativeControllerRecovery(tx, { companyId, issueId, agentId, runId, retryAt: new Date(0), waitingForOwner: owner });
        await recordWarmSessionOwnerClosed(tx, { companyId, ...owner });
        await check(tx);
        if (!commit) throw rollback;
      });
    } catch (error) { if (error !== rollback) throw error; }
  }
  const due = (tx: Db, now = new Date()) => claimNativeSessionResumptions({ db: tx, runIds: [runId],
    runnerInstanceId: "waiter", now, deferIneligible: false, onError: error => { throw error; } });
  const read = async (tx: Db) => ({
    run: (await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
    issue: (await tx.select().from(issues).where(eq(issues.id, issueId)))[0]!,
    wake: (await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!,
    owner: (await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!,
  });
  // Deferred promotion renames only the receipt reason; the saved stall context stays.
  const promote = async (tx: Db) => {
    await tx.update(agentWakeupRequests).set({ reason: "issue_execution_promoted" })
      .where(eq(agentWakeupRequests.id, requestId));
    expect((await read(tx)).wake).toMatchObject({ reason: "issue_execution_promoted", status: "claimed", runId });
  };
  const revokeAccess = async (tx: Db, target: "blocker" | "co-blocker") => {
    const revoked = await tx.update(issueAccessGrants).set({ revokedAt: new Date() }).where(and(
      eq(issueAccessGrants.issueId, target === "blocker" ? blocker : coBlocker), isNull(issueAccessGrants.revokedAt))).returning();
    expect(revoked).toHaveLength(1);
  };

  it.each(["agent", "person"])("withholds a saved private title if the %s loses access during handover", role => withWaiter(async tx => {
    const readable = async () => (await authorizationService(tx).decide({
      actor: { type: "agent", companyId, agentId, onBehalfOfUserId: member }, action: "issue:read",
      resource: { type: "issue", companyId, issueId: blocker, status: "blocked" },
    })).allowed;
    expect(await readable()).toBe(true);
    if (role === "agent") await tx.update(issueAccessGrants).set({ revokedAt: new Date() }).where(eq(issueAccessGrants.issueId, blocker));
    else await tx.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, blocker));
    expect(await readable()).toBe(false);
    expect((await read(tx)).run.runnerProfileJson?.nativeExecutionInput).toMatchObject({ task: { prompt: savedPrompt } });
    expect(await due(tx)).toEqual([]);
    expect(await due(tx, new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000))).toEqual([]);
    expect(await read(tx)).toMatchObject({ issue: { status: "blocked", executionRunId: null }, run: { status: "cancelled" } });
  }));

  it("keeps the native stall exception after deferred promotion renamed its notification", () => withWaiter(async tx => {
    // Deferred promotion renames the receipt reason while leaving its
    // idempotency key, payload and saved stall context intact.
    await tx.update(agentWakeupRequests).set({ reason: "issue_execution_promoted" })
      .where(eq(agentWakeupRequests.id, requestId));
    expect((await read(tx)).wake).toMatchObject({ reason: "issue_execution_promoted", status: "claimed", runId });
    expect((await due(tx)).map(claim => claim.runId)).toEqual([runId]);
  }));

  it.each(["blocker", "co-blocker"] as const)("denies a promoted stalled-blocker receipt at claim when access to the %s is revoked", target => withWaiter(async tx => {
    await promote(tx);
    const before = await read(tx);
    expect(before.run.runnerProfileJson?.nativeExecutionInput).toMatchObject({ task: { prompt: savedPrompt } });
    expect(await preparedRunInteractionDeliveryDenied(tx, before.run)).toBe(false);
    await revokeAccess(tx, target);
    expect(await preparedRunInteractionDeliveryDenied(tx, before.run)).toBe(true);
    expect(await due(tx)).toEqual([]);
    expect((await read(tx)).run.runnerProfileJson).toEqual(before.run.runnerProfileJson);
    const bound = new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
    expect(await due(tx, bound)).toEqual([]);
    const after = await read(tx);
    expect(after).toMatchObject({
      issue: { status: "blocked", executionRunId: null },
      run: { status: "cancelled", errorCode: "issue_dependencies_blocked", runnerProfileJson: before.run.runnerProfileJson },
      wake: { status: "cancelled" },
      owner: { phase: "terminal_failure", failureCode: "issue_dependencies_blocked", nextAttemptAt: null,
        failureDetail: { obsoleteStallWakeId: requestId, providerEventsExist: false, providerSessionEstablished: false } },
    });
    const events = await tx.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    expect(events.filter(event => event.payload?.reason === "obsolete_blocker_stall")).toHaveLength(1);
    expect(events.filter(event => ["turn.accepted", "turn.started", "provider.event"].includes(event.eventType))).toEqual([]);
  }));

  it("refuses a stalled notification receipt recorded for another agent or another task", async () => {
    await withWaiter(async tx => {
      const otherAgentId = randomUUID();
      await tx.insert(agents).values({ id: otherAgentId, companyId, name: "Other agent", status: "idle", role: "engineer",
        adapterType: "process", adapterConfig: { command: "true" } });
      await tx.update(agentWakeupRequests).set({ agentId: otherAgentId }).where(eq(agentWakeupRequests.id, requestId));
      expect(await due(tx)).toEqual([]);
      expect((await read(tx)).run.status).toBe("running");
    });
    await withWaiter(async tx => {
      await tx.update(agentWakeupRequests).set({
        payload: { issueId: coBlocker, stalledIssueId: blocker, recoveryAction: { id: action } },
      }).where(eq(agentWakeupRequests.id, requestId));
      expect(await due(tx)).toEqual([]);
      expect((await read(tx)).run.status).toBe("running");
    });
  });

  it("checks the saved notification again when access changes after claim but before dispatch", () => withWaiter(async tx => {
    const [claim] = await due(tx);
    expect(claim?.runId).toBe(runId);
    const { run } = await read(tx);
    expect(await preparedRunInteractionDeliveryDenied(tx, run)).toBe(false);
    await tx.update(issueAccessGrants).set({ revokedAt: new Date() }).where(eq(issueAccessGrants.issueId, blocker));
    expect(await preparedRunInteractionDeliveryDenied(tx, run)).toBe(true);
    expect((await read(tx)).run.runnerProfileJson).toEqual(run.runnerProfileJson);
  }));

  it.each(["blocker", "co-blocker"] as const)("denies a promoted stalled-blocker receipt at dispatch when access to the %s is revoked", target => withWaiter(async tx => {
    await promote(tx);
    const [claim] = await due(tx);
    expect(claim?.runId).toBe(runId);
    const { run } = await read(tx);
    expect(await preparedRunInteractionDeliveryDenied(tx, run)).toBe(false);
    const reservation = await reserveRunBudget(tx, companyId, runId, null, {}, claim!.leaseOwner, agentId);
    await revokeAccess(tx, target);
    expect(await preparedRunInteractionDeliveryDenied(tx, (await read(tx)).run)).toBe(true);
    let sent = false;
    const result = await createPostgresRunDispatchAdapter(tx).dispatchResolvedInteractionIfCurrent({
      companyId, runId, recoveryLeaseOwner: claim!.leaseOwner, reservationId: reservation.id,
      expectedStatus: "running", enforceContinuationOwnership: false, now: new Date(),
      dispatch: async () => { sent = true; },
    });
    expect(sent).toBe(false);
    expect(result).toMatchObject({ dispatched: false, admissionBlockReason: "The saved notification is no longer permitted" });
    const after = await read(tx);
    expect(after.run.runnerProfileJson).toEqual(run.runnerProfileJson);
    expect((after.run.usageJson as { budgetDispatch?: { handedOffAt?: string } }).budgetDispatch?.handedOffAt).toBeUndefined();
    expect(after.owner).toMatchObject({ phase: "observed", leaseOwner: claim!.leaseOwner });
    const events = await tx.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    expect(events.filter(event => ["turn.accepted", "turn.started", "provider.event"].includes(event.eventType))).toEqual([]);
  }));

  it("withholds the saved co-blocker summary at claim even after its edge is gone", () => withWaiter(async tx => {
    await tx.update(issueAccessGrants).set({ revokedAt: new Date() }).where(eq(issueAccessGrants.issueId, coBlocker));
    expect((await due(tx)).length).toBe(0);
  }));

  it.each(["trigger", "co-blocker", "neither"])("rechecks access at handoff, revoked = %s", which => withWaiter(async tx => {
    const revoked = which !== "neither";
    const [claim] = await due(tx);
    const { run } = await read(tx);
    expect(await preparedRunInteractionDeliveryDenied(tx, run)).toBe(false);
    const reservation = await reserveRunBudget(tx, companyId, runId, null, {}, claim!.leaseOwner, agentId);
    if (revoked) await tx.update(issueAccessGrants).set({ revokedAt: new Date() })
      .where(eq(issueAccessGrants.issueId, which === "trigger" ? blocker : coBlocker));
    let sent = false;
    const result = await createPostgresRunDispatchAdapter(tx).dispatchResolvedInteractionIfCurrent({
      companyId, runId, recoveryLeaseOwner: claim!.leaseOwner, reservationId: reservation.id,
      expectedStatus: "running", enforceContinuationOwnership: false, now: new Date(),
      dispatch: async () => { sent = true; },
    });
    expect(sent).toBe(!revoked);
    expect(result.dispatched).toBe(!revoked);
    if (!revoked) {
      await tx.update(issueAccessGrants).set({ revokedAt: new Date() }).where(eq(issueAccessGrants.issueId, coBlocker));
      const launch = await createPostgresRunDispatchAdapter(tx).admitReplacementRunnerLaunch!({
        companyId, runId, recoveryLeaseOwner: claim!.leaseOwner, expectedStatus: "running", enforceContinuationOwnership: false,
        configurationFence: async (_tx, _id, lockIssue) => lockIssue(),
      });
      expect(launch).toMatchObject({ admitted: false, reason: "The saved notification is no longer permitted" });
    }
  }));

  it("reclaims only the same stalled notification, not the blocked deliverable", () => withWaiter(async tx => {
    const before = await read(tx);
    expect(before.issue).toMatchObject({ status: "blocked", executionRunId: runId });
    const claims = await due(tx);
    expect(claims.map(c => c.runId)).toEqual([runId]);
    expect(await due(tx)).toEqual([]);
    expect(await read(tx)).toMatchObject({ issue: { status: "blocked", executionRunId: runId },
      run: { status: "running", runnerProfileJson: { sessionCheckpoint: checkpoint }, contextSnapshot: { dependencyBlockedInteraction: true } },
      wake: { status: "claimed", runId }, owner: { phase: "observed", leaseOwner: claims[0]!.leaseOwner, attempt: 0 } });
  }));

  it.each([false, true])("keeps a blocked parent through a stalled child notice, pending approval = %s", approval => withWaiter(async tx => {
    await tx.update(issues).set({ parentId: issueId }).where(eq(issues.id, blocker));
    await tx.delete(issueRelations).where(eq(issueRelations.issueId, blocker));
    const block = { unblockDescriptor: { owner: "board" as const, action: "Resolve the child escalation" },
      blockedTransitionAt: new Date(Date.now() - 20_000), blockedOwnerNotifiedAt: new Date(Date.now() - 10_000) };
    await tx.update(issues).set(block).where(eq(issues.id, issueId));
    const [claim] = await due(tx);
    expect(claim?.runId).toBe(runId);
    const { issue, run } = await read(tx);
    const service = issueService(tx);
    const { isDependencyReady } = await service.getDependencyReadiness(issueId, tx);
    expect(isDependencyReady).toBe(true);
    const facts = { issueStatus: issue.status, issueAssigneeAgentId: issue.assigneeAgentId,
      issueExecutionState: issue.executionState, isDependencyReady, agentId };
    expect(shouldAutoCheckoutIssueForWake({ ...facts, contextSnapshot: { wakeReason: "issue_assigned" } })).toBe(true);
    expect(shouldAutoCheckoutIssueForWake({ ...facts, contextSnapshot: { wakeReason: "issue_blocker_stalled" } })).toBe(true);
    if (shouldAutoCheckoutIssueForWake({ ...facts, contextSnapshot: run.contextSnapshot })) {
      await service.checkout(issueId, agentId, ["todo", "backlog", "blocked"], run.id, { companyId });
    }
    expect((await read(tx)).issue).toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: runId, ...block });
    const contractId = randomUUID();
    await tx.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 2,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Respond", criteria: [{ id: "objective", requirement: "Respond" }] },
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await tx.update(heartbeatRuns).set({ runnerInstanceId: contractId, completionContractId: contractId, completionContractSha256: contractId })
      .where(eq(heartbeatRuns.id, runId));
    const identity = { companyId, issueId, agentId, runId, sessionId: normalizedSessionId };
    const port = new PaperclipControlPlanePort(tx, { ...identity, completionContractId: contractId, completionContractSha256: contractId,
      sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: contractId });
    await port.completeRun({ callerResultId: randomUUID(), result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
      continuation: { kind: "response_wake", summary: "Wait for input", idempotencyKey: `response:${runId}` } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded", turnTerminalState: "completed", runTerminalState: "succeeded" } });
    await tx.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
    if (approval) {
      const [gate] = await tx.insert(approvals).values({ companyId, type: "hire_agent", status: "pending", payload: {} }).returning();
      await tx.insert(issueApprovals).values({ companyId, issueId, approvalId: gate!.id });
    }
    await finalizeNativeRun({ db: tx, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const after = await read(tx);
    expect(after.owner.phase).toBe("committed");
    expect(after.issue).toMatchObject({ status: "blocked", ...block });
    const [decision] = await tx.select().from(statusDecisions).where(eq(statusDecisions.id, after.owner.decisionId!));
    expect(decision).toMatchObject({ toStatus: "blocked", reasonCode: approval ? "governed_response_waiting" : "response_wake_waiting_for_input" });
  }));

  async function stopAtFirstFence(tx: Db) {
    const stop = { pressedAt: new Date().toISOString(), userId: member };
    expect(await settleStartupStop(tx, (await read(tx)).run, stop, undefined, true)).toBeNull();
    // Exercise the two writes made by the request-id-free board route. Abort only
    // the second savepoint so the due pass sees exactly the first durable fence.
    await tx.execute(sql`create function pg_temp.stop_after_revocation() returns trigger language plpgsql as $$
      begin
        if old.result_json#>>'{executionCancellation,state}' = 'requested' and new.result_json ? 'startupCancellation' then
          raise exception 'second stop fence';
        end if;
        return new;
      end $$`);
    await tx.execute(sql`create trigger stop_after_revocation before update on heartbeat_runs
      for each row execute function pg_temp.stop_after_revocation()`);
    const error = await heartbeatService(tx).cancelRun(runId, "Cancelled by a user", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: member },
    }).then(() => null, (err: unknown) => err);
    expect(String((error as Error)?.cause ?? error)).toContain("second stop fence");
    const before = await read(tx);
    expect(before.run.resultJson).toMatchObject({ executionCancellation: { state: "requested" }, cancelledByUserId: member });
    expect(before.run.resultJson?.startupCancellation).toBeUndefined();
    return before;
  }

  it.each(["before accounting", "before handoff", "before replacement"])("a board Stop after claim wins %s", phase => withWaiter(async tx => {
    const [claim] = await due(tx);
    const reservation = await reserveRunBudget(tx, companyId, runId, null, {}, claim!.leaseOwner, agentId);
    const adapter = createPostgresRunDispatchAdapter(tx);
    const binding = { companyId, runId, recoveryLeaseOwner: claim!.leaseOwner, expectedStatus: "running" as const, enforceContinuationOwnership: false };
    if (phase === "before accounting") await stopAtFirstFence(tx);
    let sent = false;
    const result = await adapter.dispatchResolvedInteractionIfCurrent({ ...binding, reservationId: reservation.id, now: new Date(),
      configurationFence: async (locked, _id, lockIssue) => {
        if (phase === "before handoff") {
          // Accounting has replaced the previous budget stamp. Deliver the first
          // revocation before the final ownership read, not the startup receipt.
          await (locked as Db).update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user", cancelledByUserId: member,
            executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
        }
        await lockIssue();
      },
      dispatch: async () => { sent = true; },
    });
    expect(sent).toBe(phase === "before replacement");
    expect(result.dispatched).toBe(sent);
    if (!sent) return;
    await stopAtFirstFence(tx);
    const launch = await adapter.admitReplacementRunnerLaunch!({ ...binding, configurationFence: async (_tx, _id, lockIssue) => lockIssue() });
    expect(launch.admitted).toBe(false);
  }));

  it.each(["current", "obsolete"])("a board Stop wins before the second cancellation fence: %s", kind => withWaiter(async tx => {
    if (kind === "obsolete") await tx.update(issueRecoveryActions).set({ outcome: "restored" }).where(eq(issueRecoveryActions.id, action));
    const before = await stopAtFirstFence(tx);
    expect(await due(tx, new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1))).toEqual([]);
    const after = await read(tx);
    expect(after.run).toEqual(before.run);
    expect(after.wake).toEqual(before.wake);
    expect(after.issue).toEqual(before.issue);
    expect(after.owner).toMatchObject({ phase: "retryable_failure", leaseOwner: null });
  }));

  it.each(["obsolete", "committed", "unrelated failure", "wrong receipt", "Stop", "Stop requested", "later owner"])("drains a separate reply only after guarded release: %s", kind => withWaiter(async tx => {
    const commentId = randomUUID();
    await tx.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: member, body: "Please review." });
    // Saved behind this execution, not coalesced into its system wake.
    const [reply] = await tx.insert(agentWakeupRequests).values({ companyId, agentId, requestedByActorType: "user", requestedByActorId: member,
      reason: "issue_commented", source: "on_demand", triggerDetail: "manual", status: "deferred_issue_execution", runId: null,
      payload: { issueId, commentId, mutation: "comment", _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    const service = heartbeatService(tx);
    const drain = () => service.resumeDeferredExecutionReceipts({ companyId, requestId: reply!.id, onError: error => { throw error; } });
    const saved = async () => (await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, reply!.id)))[0]!;
    closeProcessRunAdmission();
    try {
      await drain();
      expect(await saved()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await tx.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled" }).where(eq(issueRecoveryActions.id, action));
      await due(tx, new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000));
      expect(await read(tx)).toMatchObject({ issue: { executionRunId: null }, owner: { phase: "terminal_failure" } });
      if (kind === "committed" || kind === "unrelated failure") await tx.update(nativeRunFinalizations).set({
        phase: kind === "committed" ? "committed" : "terminal_failure", failureDetail: null,
      }).where(eq(nativeRunFinalizations.runId, runId));
      if (kind === "wrong receipt") await tx.update(nativeRunFinalizations).set({
        failureDetail: sql`jsonb_set(${nativeRunFinalizations.failureDetail}, '{obsoleteStallWakeId}', to_jsonb(${randomUUID()}::text))`,
      }).where(eq(nativeRunFinalizations.runId, runId));
      if (kind.startsWith("Stop")) await tx.update(heartbeatRuns).set({ resultJson: {
        executionCancellation: { state: kind === "Stop" ? "acknowledged" : "requested" },
      } })
        .where(eq(heartbeatRuns.id, runId));
      if (kind === "later owner") await tx.update(issues).set({ executionRunId: owner.runId }).where(eq(issues.id, issueId));
      expect(await hasPendingRunCleanup(tx, companyId, runId)).toBe(true);
      await drain();
      expect(await saved()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await tx.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
        .where(eq(environmentLeases.heartbeatRunId, runId));
      expect(await hasPendingRunCleanup(tx, companyId, runId)).toBe(false);
      await drain();
      await drain();
      const next = await saved();
      if (kind !== "committed" && kind !== "obsolete") {
        expect(next).toMatchObject({ status: "deferred_issue_execution", runId: null });
        return;
      }
      expect(next.runId).toBeTruthy();
      const runs = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, reply!.id));
      expect(runs).toMatchObject([{ id: next.runId, status: "queued", contextSnapshot: { wakeCommentId: commentId } }]);
    } finally { resetProcessRunAdmissionForTests(); }
  }));

  it("does not defer the final stale check past the handover deadline", () => withWaiter(async tx => {
    await tx.update(issueRecoveryActions).set({ outcome: "restored" }).where(eq(issueRecoveryActions.id, action));
    const { waitingForOwner } = (await read(tx)).owner.failureDetail!;
    const bound = Date.parse((waitingForOwner as { since: string }).since) + WARM_OWNER_HANDOVER_TIMEOUT_MS;
    expect(await due(tx, new Date(bound - 1))).toEqual([]);
    expect((await read(tx)).owner.nextAttemptAt!.getTime()).toBe(bound);
    expect(await due(tx, new Date(bound))).toEqual([]);
    expect((await read(tx)).run.status).toBe("cancelled");
  }));

  it.each(["preparation failure", "busy directory"])("revalidates the same notification after %s", kind => withWaiter(async tx => {
    const [claim] = await due(tx);
    if (kind === "busy directory") {
      expect(await deferNativeRunForBusyAgentDirectory(tx, { companyId, runId, leaseOwner: claim!.leaseOwner,
        maxDeferrals: 3, retryAt: new Date(0) })).toBe("deferred");
    } else {
      expect(await handBackFailedResumePreparation({ db: tx, companyId, ...claim!, nextAttemptAt: new Date(0),
        failure: describeReattachPreparationFailure(new Error("agent_files_copy_insert_failed"), "instructions") })).toMatchObject({ outcome: "handed_back" });
    }
    expect((await due(tx)).map(c => c.runId)).toEqual([runId]);
  }));

  it.each(["restored", "cancelled"])("returns a %s stall without replay or an endless owner wait", outcome => withWaiter(async tx => {
    await tx.update(issueRecoveryActions).set({ outcome, status: outcome === "cancelled" ? "cancelled" : "resolved" })
      .where(eq(issueRecoveryActions.id, action));
    expect(await due(tx)).toEqual([]);
    expect((await read(tx)).owner.phase).toBe("retryable_failure");
    const later = new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
    expect(await due(tx, later)).toEqual([]);
    expect(await read(tx)).toMatchObject({ issue: { status: "blocked", executionRunId: null },
      run: { status: "cancelled", errorCode: "issue_dependencies_blocked", runnerProfileJson: { sessionCheckpoint: checkpoint } },
      wake: { status: "cancelled" }, owner: { phase: "terminal_failure", nextAttemptAt: null, leaseOwner: null } });
    expect(await due(tx, later)).toEqual([]);
    const events = await tx.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    expect(events.filter(event => event.payload?.reason === "obsolete_blocker_stall")).toHaveLength(1);
    const source = await findNativeSessionResumeRun(tx, { companyId, agentId, issueId, normalizedSessionId, beforeCreatedAt: later });
    expect(source?.id).toBe(owner.runId);
  }));

  // Past the bound these fence rows meet the refused-waiter end (a refused waiter that holds no session, has no recorded
  // Stop and is not a stall notification ends at the bound, session kept); the others keep the waiter as it is.
  const ENDED_AT_BOUND = ["other actor", "other owner", "ordinary blocked task", "wrong action", "missing action", "with a comment",
    "unrelated grant", "other wake", "other checkout", "other request", "foreign checkpoint"];
  it.each(["other actor", "other owner", "Stop", "Stop acknowledged", "provider work", "ordinary blocked task", "wrong action", "missing action",
    "with a comment", "unrelated grant", "other wake", "turn accepted", "paused", "other checkout", "other request",
    "foreign checkpoint", "competing run", "unproven hand-back", "dropped edge"])("keeps the fence: %s", reason => withWaiter(async tx => {
    if (reason === "other actor") await tx.update(agentWakeupRequests).set({ requestedByActorType: "agent" }).where(eq(agentWakeupRequests.id, requestId));
    if (reason === "other owner") await tx.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    if (reason === "Stop") await tx.update(heartbeatRuns).set({ resultJson: { nativeCancellation: { scope: "run", dispatchState: "pending" } } }).where(eq(heartbeatRuns.id, runId));
    if (reason === "Stop acknowledged") await tx.update(heartbeatRuns).set({ resultJson: { executionCancellation: { state: "acknowledged" } } })
      .where(eq(heartbeatRuns.id, runId));
    if (reason === "provider work") await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 999, eventType: "turn.started" });
    if (reason === "turn accepted") await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 999, eventType: "turn.accepted" });
    if (reason === "paused") await tx.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    if (reason === "other checkout") {
      const [other] = await tx.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", status: "succeeded" }).returning();
      await tx.update(issues).set({ checkoutRunId: other!.id }).where(eq(issues.id, issueId));
    }
    if (reason === "other wake") await tx.insert(agentWakeupRequests).values({ companyId, agentId, runId, reason: "issue_commented",
      source: "issue", status: "coalesced", payload: { issueId, commentId: randomUUID() } });
    if (reason === "other request") await tx.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.id, requestId));
    if (reason === "foreign checkpoint") await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,identity,runId}', to_jsonb(${randomUUID()}::text))`,
    }).where(eq(heartbeatRuns.id, runId));
    if (reason === "competing run") await tx.insert(heartbeatRuns).values({ companyId, agentId, issueId,
      invocationSource: "automation", status: "scheduled_retry", scheduledRetryReason: "transient_failure", scheduledRetryAt: new Date() });
    if (reason === "unproven hand-back") await tx.update(nativeRunFinalizations).set({ failureCode: "resume_preparation_failed" })
      .where(eq(nativeRunFinalizations.runId, runId));
    if (reason === "dropped edge") await tx.delete(issueRelations).where(eq(issueRelations.issueId, blocker));
    if (reason === "ordinary blocked task") await tx.update(heartbeatRuns).set({ contextSnapshot: { issueId } }).where(eq(heartbeatRuns.id, runId));
    if (reason === "missing action") await tx.update(heartbeatRuns).set({
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} #- '{blockerStall,recoveryAction,id}'`,
    }).where(eq(heartbeatRuns.id, runId));
    if (reason === "wrong action") await tx.update(heartbeatRuns).set({
      contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot}, '{blockerStall,recoveryAction,id}', to_jsonb(${randomUUID()}::text))`,
    }).where(eq(heartbeatRuns.id, runId));
    if (reason === "unrelated grant") await tx.update(agentWakeupRequests).set({ idempotencyKey: randomUUID() }).where(eq(agentWakeupRequests.id, requestId));
    if (["with a comment", "other wake", "turn accepted", "other request"].includes(reason)) {
      await tx.update(issueRecoveryActions).set({ outcome: "restored" }).where(eq(issueRecoveryActions.id, action));
    }
    if (reason === "with a comment") {
      await tx.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || jsonb_build_object('wakeCommentId',${randomUUID()}::text)` })
        .where(eq(heartbeatRuns.id, runId));
    }
    const before = await read(tx);
    const when = reason === "dropped edge" ? new Date() : new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
    expect(await due(tx, when)).toEqual([]);
    const after = await read(tx);
    // The fence holds either way: the waiter is never admitted as a stall notification, and no provider turn starts.
    // A waiter that is no stall notification, holds no session and has no recorded Stop is a refused waiter past its
    // bound, so it now ends there (the refused-waiter end): before, these rows left it running past the bound.
    if (ENDED_AT_BOUND.includes(reason)) {
      expect({ status: after.run.status, errorCode: after.run.errorCode, nativePhase: after.run.nativePhase }).toEqual({
        status: "failed", errorCode: "native_warm_owner_handover_timeout", nativePhase: "terminal_failure" });
      expect(after.run.runnerProfileJson).toEqual(before.run.runnerProfileJson);
      expect(after.issue).toMatchObject({ status: before.issue.status, checkoutRunId: before.issue.checkoutRunId,
        executionRunId: before.issue.executionRunId === runId ? null : before.issue.executionRunId });
      expect(after.wake).toMatchObject({ runId: before.wake.runId,
        status: before.wake.status === "claimed" ? "failed" : before.wake.status });
      expect(after.owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout", leaseOwner: null });
      return;
    }
    expect(after.run).toEqual(before.run);
    expect(after.issue).toEqual(before.issue);
    expect(after.wake).toEqual(before.wake);
    expect(after.owner).toMatchObject({ phase: "retryable_failure", leaseOwner: null });
  }));

  // Last: this arm commits the waiter's cancellation, so a separate worker can
  // observe only the committed receipt, including after a failed first pass.
  it("finalizes only the obsolete waiter's open capture without changing the raw bytes", async () => {
    const endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
    if (endpoint) {
      if (new URL(endpoint).hostname !== "127.0.0.1" || !process.env.PAPERCLIP_TEST_S3_BUCKET) throw new Error("Isolated bucket required");
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", process.env.PAPERCLIP_TEST_S3_BUCKET);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "a".repeat(64));
    }
    const traces = providerTraceStore(db);
    const capture = await traces.prepare({ companyId, runId, provider: "codex", requestedBy: member,
      assertWriterAuthority: async () => { expect((await read(db)).issue.executionRunId).toBe(runId); } });
    const bytes = Buffer.from('{"kind":"metadata","phase":"preparation"}\n');
    await appendFile(capture.path, bytes);
    const failures: unknown[] = [];
    const start = (connection: Db) => {
      const coordinator = createDeliveryWorkCoordinator({ owner: connection, canRun: () => true, onError: error => failures.push(error) });
      return registerProviderTraceRetentionWork(connection, coordinator, () => true);
    };
    // The storage arm starts a peer with no local writer before the owner.
    let first = endpoint ? undefined : start(db);
    try {
      await first?.ready;
      await withWaiter(async tx => {
        await tx.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled" }).where(eq(issueRecoveryActions.id, action));
        if (!endpoint) await tx.execute(sql.raw(`alter table provider_trace_records add constraint interrupt_trace_finish
          check (run_id <> '${runId}' or status = 'capturing') not valid`));
        await due(tx, new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000));
        expect((await read(tx)).run.status).toBe("cancelled");
        expect((await providerTraceStore(tx).getByRun(runId, companyId))?.status).toBe("capturing");
      }, true);
      if (endpoint) {
        first = start(createDb(temporary.connectionString));
        await first.ready;
      } else await expect.poll(() => failures.length).toBeGreaterThan(0);
    } finally { await first?.stop(); }
    expect.soft(await traces.getByRun(runId, companyId)).toMatchObject({ status: "capturing", digest: null });
    if (!endpoint) await db.execute(sql`alter table provider_trace_records drop constraint interrupt_trace_finish`);
    const retry = start(db);
    try {
      await retry.ready;
      await expect.poll(() => traces.getByRun(runId, companyId)).toMatchObject({ status: "incomplete",
        digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}` });
      expect(await readFile(capture.path)).toEqual(bytes);
      expect(await traces.readExactEntries(runId, companyId)).toEqual([{ kind: "metadata", phase: "preparation" }]);
    } finally { await retry.stop(); }
  });
});
