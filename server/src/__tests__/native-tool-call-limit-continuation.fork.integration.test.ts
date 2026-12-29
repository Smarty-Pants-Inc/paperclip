// test-budget:allow-standalone-db: fork-only caught RED for the fork's tool-call cap continuation (the Pi driver's per-run tool-call cap); the owning finalizer suites are upstream files that fork cases may not extend
// Fork: when the Pi driver's per-run tool-call cap stops a run, Paperclip continues the task itself on the same task
// session, as it does for the Runner's receipt limit, instead of binding the agent's block on its own limit to the board.
// Real PostgreSQL, the real control-plane port (the Runner's notice and the run result are appended through it), the
// real finalizer, arbiter and committer; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases, heartbeatRuns, issueRelations,
  agentTaskSessions, issueComments, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { createFreshIssueRunAdmission } from "../modules/wake-queue/application/fresh-issue-run.js";
import { createFreshIssueRunStore } from "../modules/wake-queue/adapters/postgres.js";
import { deliverReconciledExecutions, markExecutionReconciliation, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { firstPiCrashSession } from "../services/native-runtime/native-terminal-hold.js";
import { materializeNativeResumeRefusedContinuation } from "../services/native-runtime/native-provider-capacity-retry.js";
import { reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { recoveryService } from "../services/recovery/service.js";
import { continueHeldExecutions, ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { withNativeWorkspaceFinalizationOwnership } from "../services/native-runtime/native-workspace-finalization-ownership.js";
import { issueService } from "../services/issues.js";
import { agentService } from "../services/agents.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { issueApprovalService } from "../services/issue-approvals.js";
import { parkConfigurationSupersession, requeueConfigurationSupersession } from "../services/heartbeat/configuration-supersession.js";
import { requestInterruptedNativeTurnRetry } from "../services/heartbeat/restart-interrupted-turn.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { enqueueOwnQuestionDismissalWake } from "../services/native-runtime/own-question-wait.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { attentionService } from "../services/attention.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { capWakeRoutes } from "./helpers/cap-wake-routes.fork.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL, type PrpEvent, type PrpStructuredRunResult, type PrpTerminalState } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { NativePredecessorRetirementUnprovenError } from "../services/native-runtime/predecessor-retirement.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { createHeartbeatRunState, shouldResetTaskSessionForWake } from "../services/heartbeat/run-state.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";

const CAP = "pi_tool_call_limit_reached";
type Blocker = NonNullable<PrpStructuredRunResult["blocker"]>;

describe("the Pi driver's per-run tool-call cap continues the task on the same session (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const sharedCompany = { id: randomUUID(), issuePrefix: "TCC" };
  const companyId = sharedCompany.id, agentId = randomUUID(), agentName = "Shipping worker";
  const userId = randomUUID(), reviewer = "Release reviewer", otherAgent = "Workspace maintainer";

  async function seedCompany(company: typeof sharedCompany) {
    await db.insert(companies).values({ ...company, name: "Tool-call cap", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  }

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-tool-call-limit-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: reviewer, email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await seedCompany(sharedCompany);
    await db.insert(agents).values({ id: randomUUID(), companyId, name: otherAgent, status: "active", adapterType: "process" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentName, status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" } });
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  // The agent's own block on the cap, as in the reported run: current_track, naming itself.
  const selfBlocker: Blocker = { owner: { kind: "agent", name: agentName }, scope: "current_track", reasonCode: "run_tool_call_limit_reached",
    unblockAction: "Continue the task in a new run: this run reached its tool-call limit." };
  // The cap's refusal asks for this system-owned block (the pack's text).
  const capBlocker: Blocker = { owner: { kind: "system", name: "Paperclip" }, scope: "task_wide", reasonCode: "run_tool_call_limit_reached",
    unblockAction: "Continue this task in a new run." };
  const credentialBlocker: Blocker = { owner: { kind: "system", name: "Paperclip" }, scope: "task_wide", reasonCode: "credential_missing",
    unblockAction: "Connect the deploy account." };
  const personBlocker: Blocker = { owner: { kind: "user", name: "board" }, scope: "task_wide", reasonCode: "credential_missing",
    unblockAction: "Add the deploy credential to the company secrets." };

  const externalBlocker: Blocker = { owner: { kind: "external", name: "The workspace and release leads" },
    scope: "task_wide", reasonCode: "work_incomplete", unblockAction: "Confirm the release environment before continuing." };

  /** One finished Pi run of a task, its result and (optionally) the Runner's cap notice, appended through the real port. */
  async function capRun(options: { blocker?: Blocker; notice?: "bound" | "other_turn" | "none"; priorContinuations?: number;
    refusedFinishes?: "after" | "before" | "other_turn";
    disconnectAfterCommit?: boolean;
    projectLater?: boolean;
    aroundFinalize?: (issueId: string, commit: () => Promise<void>) => Promise<void>;
    beforeFinish?: (issueId: string, runId: string) => Promise<void>;
    beforeFinalize?: (issueId: string, runId: string) => Promise<void>;
    /** The Runner's synthesized result for a turn that ended with a plain reply (provider_backend.rs terminal_events). */
    plainReply?: boolean;
    /** A low-risk contract whose agent claim completes the task (completionAuthority agent_claim_policy). */
    claimPolicy?: boolean;
    /** This run follows a resource wait (workspace_busy) in a chain that already spent this many cap continuations. */
    capContinuationsBeforeWait?: number;
    /** The blocked report also asks a person for a review (an actionable attention request). */
    reviewRequest?: boolean;
    /** The run failed before reporting (a provider failure), with no cap notice of its own. */
    failed?: boolean; }, workerId = agentId, companyId: string = sharedCompany.id) {
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), contractId = randomUUID();
    const contractSha256 = `contract-${contractId}`, turnId = `turn-${runId}`;
    const revision = CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision;
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "in_progress", workMode: "standard",
      assigneeAgentId: workerId, createdByUserId: userId, responsibleUserId: userId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "tool-call-cap",
      risk: options.claimPolicy ? "low" : "standard", completionAuthority: options.claimPolicy ? "agent_claim_policy" : "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision, objective: "Ship the release notes", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    const prior = options.priorContinuations ?? 0;
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, status: "running", runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contractId, completionContractSha256: contractSha256,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: prior > 0 ? CAP : "issue_assigned" },
      ...(prior > 0 ? { scheduledRetryReason: CAP, scheduledRetryAttempt: prior } : {}),
      ...(options.capContinuationsBeforeWait !== undefined ? { scheduledRetryReason: "workspace_busy", scheduledRetryAttempt: 1 } : {}) });
    if (options.capContinuationsBeforeWait !== undefined) await db.update(heartbeatRuns).set({ contextSnapshot: {
      issueId, taskId: issueId, taskKey: issueId, wakeReason: "workspace_busy", executionRetryAccounting: { version: 1, failureRetries: 0,
        maxTurnContinuations: 0, toolCallLimitContinuations: options.capContinuationsBeforeWait } } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId: workerId, sessionId, completionContractId: contractId,
      completionContractSha256: contractSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "tool-call-cap-test" });
    await port.openRun({ identity: { companyId, agentId: workerId, issueId, runId, sessionId }, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    let sourceSeq = 0;
    const appendNotice = async () => {
      if (options.notice === "none") return;
      sourceSeq++;
      // The Runner's relay of the proxy's warning on a bound Pi turn (runner-core provider_backend.rs).
      const schemaVersion = 1;
      const notice = {
        schema: `paperclip.prp.event.v${schemaVersion}`, schemaVersion,
        sourceKind: "runner", sourceInstanceId: runnerInstanceId, sourceEventId: `${runnerInstanceId}:${runId}:${sourceSeq}`, sourceSeq,
        runId, normalizedSessionId: sessionId, turnId: options.notice === "other_turn" ? `${turnId}-earlier` : turnId, itemId: "codex-warning",
        eventType: "provider.notice.recorded", priority: 0, emittedAt: new Date().toISOString(),
        payload: { schema: `paperclip.provider.notice.v${schemaVersion}`, noticeId: "codex-warning", severity: "warning", category: CAP, scope: "turn",
          recoverable: true, userActionable: true, summary: "Paperclip tool-call limit for one run reached (450)." },
      } as unknown as PrpEvent;
      expect((await port.appendEvent(notice)).disposition).toBe("committed");
    };
    if (options.refusedFinishes !== "before") await appendNotice();
    const blocked = options.blocker !== undefined;
    const result: PrpStructuredRunResult = blocked
      ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked", summary: "Reached the tool-call limit; release notes half written.",
        completionClaim: { contractRevision: revision, objectiveSatisfied: false,
          criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
          remainingWork: [{ description: "Finish the release notes", blocksCompletion: true }] },
        evidence: [], verification: [], blocker: options.blocker,
        attentionRequests: options.reviewRequest ? [{ kind: "review", summary: "Check the half-written release notes before I go on.", ownerClass: "human" }] : [] }
      : options.plainReply
        ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "done", summary: "I stopped at the tool-call limit; Paperclip continues this task.",
          completionClaim: { contractRevision: revision, objectiveSatisfied: true,
            criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["provider:pi_rpc:agent-message"] }], remainingWork: [] },
          evidence: [{ ref: "provider:pi_rpc:agent-message" }], verification: [], attentionRequests: [] } as PrpStructuredRunResult
        : { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: revision } };
    await options.beforeFinish?.(issueId, runId);
    if (options.refusedFinishes) for (const n of [1, 2]) {
      const report: PrpStructuredRunResult = { ...result, reportedWorkDisposition: "yielded",
        continuation: { kind: "response_wake", idempotencyKey: `${runId}:wait:${n}`, summary: "Wait for a response." } };
      delete report.blocker;
      await expect(nativeCompletionFeedback(db, runId, report)).rejects.toThrow(PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL);
      // The Runner's shared app-server handler emits this diagnostic for a refused wait, not a generic tool failure.
      sourceSeq++;
      const diagnostic = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
        sourceEventId: `${runnerInstanceId}:${runId}:${sourceSeq}`, sourceSeq, runId, normalizedSessionId: sessionId,
        turnId: options.refusedFinishes === "other_turn" ? `${turnId}-earlier` : turnId, itemId: `finish-${n}`,
        eventType: "harness.diagnostic", priority: 1, emittedAt: new Date().toISOString(),
        payload: { code: "completion_wait_refused", tool: "paperclip_finish" } } as PrpEvent;
      expect((await port.appendEvent(diagnostic)).disposition).toBe("committed");
    }
    if (options.refusedFinishes === "before") await appendNotice();
    if (options.failed) Object.assign(result, { reportedWorkDisposition: "needs_review", summary: "The provider failed before the run finished.",
      completionClaim: { contractRevision: revision, objectiveSatisfied: false, criteria: [{ criterionId: "objective", status: "unknown", evidenceRefs: [] }],
        remainingWork: [{ description: "Finish the release notes", blocksCompletion: true }] }, evidence: [], verification: [], attentionRequests: [] });
    const terminal: PrpTerminalState = options.failed
      ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed", runTerminalState: "failed", reportedWorkDisposition: "needs_review" }
      : { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: blocked ? "blocked" : "done" };
    await port.completeRun({ result, terminal, turnId, callerResultId: `${runId}:result` });
    if (!options.projectLater) await db.update(heartbeatRuns).set({ status: options.failed ? "failed" : "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await options.beforeFinalize?.(issueId, runId);
    const finalize = (connection: typeof db) => {
      const commit = async () => { await finalizeNativeRun({ db: connection, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: !options.projectLater }); };
      return options.aroundFinalize ? options.aroundFinalize(issueId, commit) : commit();
    };
    if (options.disconnectAfterCommit) {
      // Drop the controller's pool after committing the decision, before its
      // workspace-owner finally can retire the receipt. No release drain runs.
      const controller = createDb(temporary.connectionString, { maxConnections: 6 });
      let committed = false;
      try {
        await expect(withNativeWorkspaceFinalizationOwnership({ db: controller, companyId, runId }, async () => {
          await finalize(controller);
          committed = true;
          await controller.$client.end({ timeout: 1 });
        })).rejects.toThrow();
        expect(committed).toBe(true);
      } finally {
        await controller.$client.end({ timeout: 1 });
      }
    } else await finalize(db);
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const retries = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { decision: decision!, retries, issue: issue!, issueId, runId };
  }

  it.each(["external", "no refusal", "refusal before cap", "refusal on other turn", "no cap", "other turn", "person", "person reason", "another agent"])(
    "continues a task-wide external block only after a cap then a refused finish: %s", async scenario => {
      const blocker: Blocker = scenario === "person" ? { ...externalBlocker, owner: { kind: "user", name: reviewer } }
        : scenario === "another agent" ? { ...externalBlocker, owner: { kind: "agent", name: otherAgent } }
        : scenario === "person reason" ? { ...externalBlocker, reasonCode: "credential_missing" } : externalBlocker;
      const { issue, retries, decision } = await capRun({ blocker,
        refusedFinishes: scenario === "no refusal" ? undefined : scenario === "refusal before cap" ? "before"
          : scenario === "refusal on other turn" ? "other_turn" : "after",
        notice: scenario === "no cap" ? "none" : scenario === "other turn" ? "other_turn" : "bound" });
      const feed = await attentionService(db).list(companyId, { userId, view: "all" });
      const cards = feed.items.filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issue.id);
      if (scenario === "external") {
        expect.soft(cards).toHaveLength(0);
        expect.soft(issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
        expect.soft(decision.reasonCode).toBe(CAP);
        expect(retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: CAP, scheduledRetryAttempt: 1 }]);
        expect(shouldResetTaskSessionForWake(retries[0]!.contextSnapshot as Record<string, unknown>)).toBe(false);
      } else {
        expect(issue).toMatchObject({ status: "blocked", assigneeAgentId: agentId,
          unblockDescriptor: { owner: scenario === "person" ? { userId } : "board", action: blocker.unblockAction } });
        expect(cards.filter(card => card.dedupKey.startsWith("blocked-owner:"))).toHaveLength(1);
        expect(retries).toEqual([]);
      }
    }, 120_000);

  it("turns the agent's own block on the cap into a continuation on the same session, not a board item", async () => {
    const { decision, retries, issue } = await capRun({ blocker: selfBlocker });
    expect(decision).toMatchObject({ reasonCode: CAP, toStatus: "in_progress" });
    expect(issue.status).toBe("in_progress");
    expect(issue.unblockDescriptor ?? null).toBeNull();
    expect(retries).toHaveLength(1);
    const [retry] = retries;
    expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: CAP, scheduledRetryAttempt: 1 });
    const context = retry!.contextSnapshot as Record<string, unknown>;
    expect(context).toMatchObject({ wakeReason: CAP, livenessContinuationReason: CAP });
    expect(String(context.livenessContinuationInstruction)).toContain("do not report a blocker for the tool-call limit");
    // The same task session: the continuation does not ask for a fresh one.
    expect(context).not.toHaveProperty("forceFreshSession");
    expect(shouldResetTaskSessionForWake(context)).toBe(false);
  }, 120_000);

  it("binds the same block as before when the run carries no cap notice on its turn", async () => {
    for (const notice of ["none", "other_turn"] as const) {
      const { decision, retries } = await capRun({ blocker: selfBlocker, notice });
      expect(decision.reasonCode).toBe("current_track_blocker_waiting");
      expect(retries).toHaveLength(0);
    }
  }, 120_000);

  it("starts no continuation after a person's Stop on a run that also reached the cap", async () => {
    for (const report of [{ plainReply: true }, { blocker: capBlocker }]) {
      const { decision, retries, issue } = await capRun({ ...report, beforeFinalize: async (_issueId, runId) => {
        // The Stop route's mark on a live turn (heartbeat/run-control.ts).
        await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
          || ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), userId } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
      } });
      expect.soft(retries).toEqual([]);
      expect.soft(decision).toMatchObject({ reasonCode: "response_wake_waiting_for_input", toStatus: "in_progress" });
      expect.soft(issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    }
  }, 120_000);

  it("saves no Stop wait for a task that another run took before the commit", async () => {
    const successor = randomUUID(), key = `stop_owner_${randomUUID().replaceAll("-", "")}`;
    const { decision, issue, retries } = await capRun({ plainReply: true, claimPolicy: true, beforeFinalize: async (_task, runId) => {
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
        || ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), userId } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    }, aroundFinalize: async (task, commit) => {
      // Hold the finalizer between its reading of the task and its commit. A successor claims the task there,
      // which does not change the task's status version.
      await db.execute(sql.raw(`create function ${key}() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(hashtextextended('${key}', 0)); return NEW; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${key} after update of phase on native_run_finalizations for each row
          when (NEW.issue_id = '${task}' and NEW.phase = 'arbitrating') execute function ${key}()`));
        let finishing: Promise<void> | undefined;
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
          finishing = commit();
          await expect.poll(async () => (await tx.execute(sql`select pending.pid from pg_locks pending join pg_locks holder
            using (locktype, database, classid, objid, objsubid) where holder.pid = pg_backend_pid() and holder.granted
            and not pending.granted and pending.locktype = 'advisory'`)).length, { timeout: 10_000 }).toBe(1);
          await tx.insert(heartbeatRuns).values({ id: successor, companyId, agentId, status: "running", contextSnapshot: { issueId: task } });
          await tx.update(issues).set({ executionRunId: successor }).where(eq(issues.id, task));
        });
        await finishing;
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${key} on native_run_finalizations`));
        await db.execute(sql.raw(`drop function if exists ${key}()`));
      }
    } });
    expect(decision.reasonCode).toBe("completion_run_superseded");
    expect(issue).toMatchObject({ status: "in_progress", executionRunId: successor });
    expect(retries).toEqual([]);
  }, 120_000);

  it("still binds a blocker that only a person can resolve, and lets a finished task finish", async () => {
    const person = await capRun({ blocker: personBlocker });
    expect(person.decision.reasonCode).not.toBe(CAP);
    expect(person.issue.status).toBe("blocked");
    expect(person.retries).toHaveLength(0);
    const done = await capRun({});
    expect(done.decision.reasonCode).not.toBe(CAP);
    expect(done.retries).toHaveLength(0);
  }, 120_000);

  it("continues a run that obeyed the cap with a plain reply (the Runner's synthesized done) once, never closing the task", async () => {
    for (const claimPolicy of [true, false]) {
      const { decision, retries, issue } = await capRun({ plainReply: true, claimPolicy });
      expect(decision).toMatchObject({ reasonCode: CAP, toStatus: "in_progress" });
      expect(issue.status).toBe("in_progress");
      expect(retries).toHaveLength(1);
      expect(retries[0]).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: CAP });
      expect(retries[0]!.contextSnapshot).not.toHaveProperty("forceFreshSession");
    }
  }, 120_000);

  it("keeps a real finish after the cap Done", async () => {
    const { decision, retries, issue } = await capRun({ claimPolicy: true });
    expect(decision.reasonCode).toBe("completion_claim_policy_accepted");
    expect(issue.status).toBe("done");
    expect(retries).toHaveLength(0);
  }, 120_000);

  it("continues the cap's system-owned block once on the same session, and a person's later block stops that run", async () => {
    const { decision, retries, issue, issueId } = await capRun({ blocker: capBlocker });
    expect(decision).toMatchObject({ reasonCode: CAP, toStatus: "in_progress" });
    expect(issue.status).toBe("in_progress");
    expect(retries).toHaveLength(1);
    expect(retries[0]!.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(shouldResetTaskSessionForWake(retries[0]!.contextSnapshot as Record<string, unknown>)).toBe(false);
    // A person blocks the task before the 5 s continuation starts: the scheduled run must not start.
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    expect(await createPostgresRunDispatchAdapter(db).evaluateScheduledRetryGate({ companyId, runId: retries[0]!.id,
      retryReasonOverride: CAP, now: new Date() })).toMatchObject({ allowed: false, errorCode: "issue_blocked" });
  }, 120_000);

  it("waits for a person on a credential, permission, policy or budget block even after the cap", async () => {
    const { decision, retries, issue } = await capRun({ blocker: credentialBlocker });
    expect(decision.reasonCode).not.toBe(CAP);
    expect(issue.status).toBe("blocked");
    expect(retries).toHaveLength(0);
  }, 120_000);

  it("keeps the cap's continuation count across a resource wait", async () => {
    const { decision, retries } = await capRun({ blocker: capBlocker, capContinuationsBeforeWait: 3 });
    expect(decision.reasonCode).toBe("pi_tool_call_limit_continuation_exhausted");
    expect(retries).toHaveLength(0);
  }, 120_000);

  it("makes the person's review card for a cap block that asks for one, and schedules no cap retry", async () => {
    const { decision, retries } = await capRun({ blocker: selfBlocker, reviewRequest: true });
    expect(decision.reasonCode).not.toBe(CAP);
    expect(decision.reasonCode).toBe("actionable_attention_pending");
    expect(retries).toHaveLength(0);
  }, 120_000);

  it("hands the cap count on when a cap continuation fails before its next cap stop", async () => {
    const { decision, runId } = await capRun({ notice: "none", failed: true, priorContinuations: 2 });
    expect(decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
    const [wake] = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .filter(row => String(row.idempotencyKey).endsWith(":retry") && (row.payload as Record<string, unknown>)?.nativeDecisionId === decision.id);
    expect(wake, `the failed run's retry wake (source ${runId})`).toBeDefined();
    const context = (wake!.payload as { _paperclipWakeContext?: Record<string, unknown> })._paperclipWakeContext;
    expect(context?.executionRetryAccounting).toMatchObject({ toolCallLimitContinuations: 2 });
  }, 120_000);

  it.each(["chat", "late chat", "child", "late child", "late chat after a person's Stop", "late child after a person's Stop"])("a capped plain reply yields to the queued %s", async kind => {
    const id = randomUUID();
    const chat = kind.includes("chat");
    const late = kind.startsWith("late");
    const trigger = `late_input_${id.replaceAll("-", "")}`;
    try {
      const { decision, retries, issue } = await capRun({ plainReply: true, claimPolicy: true, beforeFinalize: async (issueId, runId) => {
        if (kind.endsWith("Stop")) await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
          || ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), userId } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
        const context = chat ? { chatConversationId: randomUUID(), wakeReason: "issue_commented" }
          : { nativeChildCompletionDecisionId: randomUUID(), completedChildIssueId: randomUUID(),
            childIssueSummaries: [{ summary: "The child has finished." }], wakeReason: "issue_children_completed" };
        const payload = { issueId, _paperclipWakeContext: context };
        if (late) {
          // The outbox becomes visible between the finalizer's first read and its locked decision.
          await db.execute(sql.raw(`create function ${trigger}() returns trigger language plpgsql as $$begin
            insert into agent_wakeup_requests (id, company_id, agent_id, source, trigger_detail, reason, status,
              requested_by_actor_type, requested_by_actor_id, payload) values ('${id}', '${companyId}', '${agentId}',
              'automation', 'system', '${chat ? "issue_execution_deferred" : "issue_children_completed"}',
              '${chat ? "deferred_issue_execution" : "queued"}', 'system', '${chat ? "chat-inbound" : "native-status-committer"}',
              '${JSON.stringify(payload)}'::jsonb) on conflict (id) do nothing;
            return NEW; end $$`));
          await db.execute(sql.raw(`create trigger ${trigger} after update of phase on native_run_finalizations for each row
            when (NEW.run_id = '${runId}' and NEW.phase = 'arbitrating') execute function ${trigger}()`));
        } else {
          await db.insert(agentWakeupRequests).values({ id, companyId, agentId, source: "automation", triggerDetail: "system",
            reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
            requestedByActorId: chat ? "chat-inbound" : `native-status-wake-dispatch:${randomUUID()}`, payload });
        }
      } });
      expect.soft(decision.reasonCode).toBe(chat ? "native_blocker_superseded_by_queued_request" : "native_child_completion_pending");
      expect.soft(retries).toEqual([]);
      expect(issue).toMatchObject({ status: "in_progress", executionRunId: null });
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0])
        .toMatchObject({ status: late && !chat ? "queued" : "deferred_issue_execution", runId: null });
    } finally {
      if (late) {
        await db.execute(sql.raw(`drop trigger if exists ${trigger} on native_run_finalizations`));
        await db.execute(sql.raw(`drop function if exists ${trigger}()`));
      }
    }
  });

  it("keeps an unanswered own question dismissible after a capped plain reply", async () => {
    const id = randomUUID();
    const { issueId, decision, retries } = await capRun({ plainReply: true, claimPolicy: true, beforeFinalize: async (task, runId) => {
      await db.insert(issueThreadInteractions).values({ id, companyId, issueId: task, sourceRunId: runId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only", title: "Choose format",
        createdAt: new Date("2026-01-01T12:00:00Z"), payload: { version: 1, supersedeOnUserComment: false,
          questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
            options: [{ id: "text", label: "Text" }] }] } });
      await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: userId,
        body: "Check the release notes.", createdAt: new Date("2026-01-01T12:01:00Z") });
    } });
    expect.soft(decision).toMatchObject({ reasonCode: "own_question_unanswered", toStatus: "in_review" });
    expect.soft(retries).toEqual([]);
    await issueThreadInteractionService(db).dismissInteraction({ companyId, id: issueId }, id, { userId }, async tx => {
      await enqueueOwnQuestionDismissalWake(tx, { companyId, issueId, interactionId: id });
    });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `issue_question_dismissed:${id}`)))
      .toMatchObject([{ reason: "issue_question_dismissed", agentId, status: "queued" }]);
  });

  // Use the same release drain as heartbeat completion, not a hand-cleared execution lock.
  async function release(runId: string, { companyId = sharedCompany.id, suppressImmediateRecovery = true } = {}) {
    const prep = createHeartbeatRunPreparation(db);
    const state = createHeartbeatRunState(db);
    const unexpected = async (): Promise<never> => { throw new Error("Unexpected escalation on release"); };
    return createWakeQueue(db, {
      resolveResponsibleUserId: input => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: input => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async input => {
        const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
        return state.resolveSessionBeforeForWakeup(agent!, input.taskKey);
      },
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected },
    }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery });
  }

  it.each([0, 3])("delivers an answer after a capped external report with %i prior continuations", async priorContinuations => {
    const id = randomUUID();
    const { issueId, runId, decision, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", priorContinuations,
      beforeFinish: async (task, sourceRunId) => {
        await db.insert(issueThreadInteractions).values({ id, companyId, issueId: task, sourceRunId, createdByAgentId: agentId,
          kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", effectiveResolverPolicy: "human_only",
          title: "Choose format", createdAt: new Date("2026-01-01T12:00:00Z"), payload: { version: 1, supersedeOnUserComment: false,
            questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
              options: [{ id: "text", label: "Text" }, { id: "pdf", label: "PDF" }] }] } });
        await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: userId,
          body: "Check the release notes.", createdAt: new Date("2026-01-01T12:01:00Z") });
      } });
    expect.soft(decision).toMatchObject({ reasonCode: "own_question_unanswered", toStatus: "in_review" });
    expect.soft(retries).toHaveLength(0);
    await release(runId);
    const [worker] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('answer received')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    try {
      await issueThreadInteractionService(db).answerQuestions({ companyId, id: issueId }, id,
        { answers: [{ questionId: "format", optionIds: ["text"] }] }, { userId });
      const heartbeat = heartbeatService(db);
      const delivery = await questionResponseDeliveryService(db, { heartbeat }).deliver(id);
      await heartbeat.drainActiveRunExecutions();
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      expect(runs.filter(row => row.contextSnapshot?.interactionId === id)).toMatchObject([{ id: delivery!.targetRunId,
        status: "succeeded", contextSnapshot: { interactionStatus: "answered" }, stdoutExcerpt: expect.stringContaining("answer received") }]);
    } finally {
      await db.update(agents).set({ adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig }).where(eq(agents.id, agentId));
    }
  });

  const pluginHost = () => buildHostServices(db, randomUUID(), "paperclip.gateway", createPluginEventBus(), undefined,
    { heartbeatRuntimeEnv: {} });

  it("still coalesces a relayed user comment into an ordinary scheduled agent continuation", async () => {
    const { issueId, retries } = await capRun({ notice: "none", blocker: { ...selfBlocker, scope: "task_wide" } });
    expect(retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: "native_agent_blocker_continuation" }]);
    const comment = await pluginHost().issues.createComment({ companyId, issueId, actorUserId: userId, body: "Include this detail." });
    expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.requestedByActorId, userId), sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`)))
      .toMatchObject([{ status: "coalesced", runId: retries[0]!.id }]);
  });

  async function pendingCap(label: string, options: {
    companyId?: string; orphaned?: boolean; projectLater?: boolean; completedPrerequisite?: string;
  } = {}) {
    const { companyId = sharedCompany.id, orphaned = false, projectLater = false, completedPrerequisite } = options;
    const worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: `Worker ${label}`, status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const { issueId, runId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", claimPolicy: true,
      disconnectAfterCommit: orphaned, projectLater, beforeFinish: async (task, source) => {
        await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task));
        if (completedPrerequisite) {
          await db.insert(issues).values({ id: completedPrerequisite, companyId, title: "Source notes", status: "done",
            completedAt: new Date(Date.now() - 12_000_000) });
          await db.insert(issueRelations).values({ companyId, issueId: completedPrerequisite, relatedIssueId: task, type: "blocks" });
        }
      } }, worker, companyId);
    const cap = retries[0]!;
    const routes = capWakeRoutes(db, companyId, worker, userId);
    const adapter = createPostgresRunDispatchAdapter(db);
    const due = (ms = 0) => adapter.promoteOrCancelDueRetry({ companyId, runId: cap.id, now: new Date(cap.scheduledRetryAt!.getTime() + ms) });
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, worker));
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const processWorker = () => db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, worker));
    return { worker, issueId, runId, cap, routes, due, wakes, runs, processWorker };
  }

  it("keeps a taskKey-only agent wake off the cancellable cap attempt", async () => {
    const { worker, issueId, runId, cap, routes, wakes, processWorker } = await pendingCap("matching task key");
    await release(runId);
    await processWorker();
    const [caller] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, responsibleUserId: userId,
      status: "running", startedAt: new Date(), contextSnapshot: {} }).returning();
    const next = await routes.wakeByKey(issueId, caller!.id);
    expect.soft(next).not.toBe(cap.id);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, caller!.id));
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await wakes()).filter(w => w.reason === "request_followup")).toMatchObject([{ runId: next, requestedByActorType: "agent" }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next))).toMatchObject([{ agentId: worker,
      status: "succeeded", contextSnapshot: { taskKey: issueId, wakeReason: "request_followup" } }]);
  });

  // Finish the actual admitted wake through the native port and release drain,
  // without a provider. No delivery of a deferred comment is simulated here.
  async function finishAdmitted(issueId: string, worker: string, runId: string, duringTurn: () => Promise<void> | "cap", dismissed = false) {
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256 }).where(eq(heartbeatRuns.id, runId));
    // A dismissal wake is execution-only: it never checks out in_review.
    if (dismissed) await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    else await issueService(db).checkout(issueId, worker, ["todo", "blocked", "in_progress"], runId);
    const identity = { companyId, issueId, agentId: worker, runId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "cap-done" });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, runId));
    let sourceSeq = 0;
    const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>) => {
      sourceSeq++;
      return port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
        sourceEventId: `${runnerInstanceId}:${sourceSeq}`, sourceSeq, runId, normalizedSessionId: sessionId, turnId: `turn-${runId}`,
        eventType, priority: 0, emittedAt: new Date().toISOString(), payload } as PrpEvent);
    };
    for (const type of ["turn.submitted", "turn.started", "turn.accepted"] as const) await event(type, {});
    const again = await duringTurn() === "cap";
    if (again) await event("provider.notice.recorded", { schema: "paperclip.provider.notice.v1", noticeId: "codex-warning",
      severity: "warning", category: CAP, scope: "turn", recoverable: true, userActionable: true, summary: "Tool-call limit reached." });
    const result: PrpStructuredRunResult = again ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked",
      blocker: dismissed ? externalBlocker : capBlocker, completionClaim: { contractRevision: CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision,
        objectiveSatisfied: false, criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
        remainingWork: [{ description: "Finish the checklist", blocksCompletion: true }] }, evidence: [], verification: [] }
      : CONTROL_PLANE_CONFORMANCE_RESULT;
    if (dismissed) {
      const report: PrpStructuredRunResult = { ...result, reportedWorkDisposition: "yielded",
        continuation: { kind: "response_wake", idempotencyKey: `${runId}:wait`, summary: "Wait for a response." } };
      delete report.blocker;
      await expect(nativeCompletionFeedback(db, runId, report)).rejects.toThrow(PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL);
      await event("harness.diagnostic", { code: "completion_wait_refused", tool: "paperclip_finish" });
    }
    await port.completeRun({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: result.reportedWorkDisposition },
      turnId: `turn-${runId}`, callerResultId: `${runId}:result` });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toMatchObject([dismissed ? { toStatus: "blocked" } : again ? { reasonCode: CAP } : { toStatus: "done" }]);
    await release(runId);
  }

  async function occupy(worker: string) {
    const [slot] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "running", startedAt: new Date(), contextSnapshot: {} }).returning();
    return () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot!.id));
  }

  async function runSaved(task: Awaited<ReturnType<typeof pendingCap>>, ids: string[]) {
    const { worker, routes, runs, issueId, processWorker } = task;
    await processWorker();
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    const consumers = (await runs()).filter(row => row.status === "succeeded").flatMap(row => row.contextSnapshot?.wakeCommentIds ?? []);
    expect.soft(consumers.sort()).toEqual([...ids].sort());
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: ids })).toEqual(new Set(ids));
  }

  it.each(["quiet", "new input"])("puts a second cap through the same gate: %s", async order => {
    const task = await pendingCap(`second ${order}`);
    const { worker, runId, cap, issueId, due, routes, runs } = task;
    await release(runId);
    expect(await due()).toMatchObject({ outcome: "promoted" });
    await finishAdmitted(issueId, worker, cap.id, () => "cap");
    const second = (await runs()).find(r => r.retryOfRunId === cap.id)!;
    expect(second).toMatchObject({ status: "scheduled_retry", scheduledRetryAttempt: 2 });
    const free = await occupy(worker);
    const ids = order === "quiet" ? [] : [await routes.agentComment(issueId, true)];
    if (!ids.length) expect(await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({
      companyId, runId: second.id, now: second.scheduledRetryAt! })).toMatchObject({ outcome: "promoted" });
    await free();
    await runSaved(task, ids);
    expect((await runs()).find(row => row.id === second.id)).toMatchObject(ids.length
      ? { status: "cancelled", startedAt: null } : { status: "succeeded" });
  });

  it("keeps the original board action when a dismissal wake hits the cap in review", async () => {
    const question = randomUUID(), worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: "Question owner", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const { issueId, runId, issue } = await capRun({ notice: "none", plainReply: true, claimPolicy: true, beforeFinalize: async (task, source) => {
      await db.insert(issueThreadInteractions).values({ id: question, companyId, issueId: task, sourceRunId: source, createdByAgentId: worker,
        kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only", title: "Choose format",
        createdAt: new Date("2026-01-01T12:00:00Z"), payload: { version: 1, supersedeOnUserComment: false,
          questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
            options: [{ id: "text", label: "Text" }] }] } });
      await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: userId,
        body: "Check the release notes.", createdAt: new Date("2026-01-01T12:01:00Z") });
    } }, worker);
    expect(issue.status).toBe("in_review");
    await release(runId);
    const free = await occupy(worker);
    await issueThreadInteractionService(db).dismissInteraction({ companyId, id: issueId }, question, { userId }, async tx => {
      await enqueueOwnQuestionDismissalWake(tx, { companyId, issueId, interactionId: question });
    });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `issue_question_dismissed:${question}`));
    await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId, requestId: wake!.id });
    const [dismissal] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
    expect(dismissal?.contextSnapshot?.wakeReason).toBe("issue_question_dismissed");
    await free();
    await finishAdmitted(issueId, worker, dismissal!.id, () => "cap", true);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, dismissal!.id))).toHaveLength(0);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "blocked",
      unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } }]);
  });

  it.each(["claimed child", "queued child", "pending approval", "revision approval", "cleared approval"])("fresh admission respects %s", async order => {
    const task = await pendingCap(order);
    const { issueId, runId, cap, worker, due, routes, runs, processWorker } = task;
    await release(runId);
    const report = randomUUID(), decision = randomUUID();
    if (order.endsWith("child")) {
      const child = randomUUID();
      await db.insert(issues).values({ id: child, companyId, parentId: issueId, status: "done", title: "Child" });
      await db.insert(agentWakeupRequests).values({ id: report, companyId, agentId: worker, source: "automation", triggerDetail: "system",
        reason: "issue_children_completed", status: order.startsWith("claimed") ? "claimed" : "queued", claimedAt: new Date(),
        requestedByActorType: "system", requestedByActorId: "native-status-committer", payload: { issueId, completedChildIssueId: child,
          _paperclipWakeContext: { issueId, wakeReason: "issue_children_completed", nativeChildCompletionDecisionId: decision,
            completedChildIssueId: child, childIssueSummaries: [{ id: child, summary: "Child complete." }] } } });
      if (order.startsWith("claimed")) expect(await routes.heartbeat.dispatchPendingNativeStatusWakeups({ companyId, requestId: report }))
        .toMatchObject({ deferred: 1 });
    } else {
      const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", requestedByAgentId: worker,
        status: order.startsWith("revision") ? "revision_requested" : "pending", payload: { title: "Proceed?" } }).returning();
      await issueApprovalService(db).link(issueId, approval!.id, { userId });
      if (order === "cleared approval") {
        await db.update(approvals).set({ status: "approved" }).where(eq(approvals.id, approval!.id));
        expect(await due()).toMatchObject({ outcome: "promoted" });
        return;
      }
    }
    if (cap) expect(await due()).toMatchObject({ outcome: "gate_suppressed" });
    // The report's own run is the continuation, so the task waits for nobody. An approval is a person's to give.
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([order.endsWith("child") ? { status: "in_progress", unblockDescriptor: null }
      : { status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } }]);
    if (order.endsWith("child")) {
      await db.update(agentWakeupRequests).set({ claimedAt: new Date(Date.now() - 61_000) }).where(eq(agentWakeupRequests.id, report));
      await processWorker();
      await routes.heartbeat.dispatchPendingNativeStatusWakeups({ companyId, requestId: report });
      await routes.heartbeat.drainActiveRunExecutions();
      expect((await runs()).filter(r => r.contextSnapshot?.nativeChildCompletionDecisionId === decision)).toMatchObject([{
        status: "succeeded", contextSnapshot: { childIssueSummaries: [{ summary: "Child complete." }] } }]);
    }
  });

  it.each(["scheduled", "queued", "workspace"])("a person owns Retry before start: %s", async order => {
    const { issueId, runId, cap, worker, due, routes, wakes, runs, processWorker } = await pendingCap(order);
    await release(runId);
    const free = await occupy(worker);
    if (order === "queued" && cap) expect(await due()).toMatchObject({ outcome: "promoted" });
    const key = randomUUID();
    const request = await routes.boardRetry(issueId, cap?.id ?? runId, key);
    expect(await routes.boardRetry(issueId, cap?.id ?? runId, key)).toBe(request);
    const click = (await wakes()).find(w => w.id === request)!;
    expect(click).toMatchObject({ requestedByActorType: "user", requestedByActorId: userId, reason: "task_retry" });
    if (cap) expect.soft((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", startedAt: null });
    const queued = (await runs()).find(r => r.id === click.runId)!;
    expect.soft(queued).toMatchObject({ status: "queued", contextSnapshot: { taskRetryRequestId: request } });
    let consumer = queued.id;
    if (order === "workspace") {
      const now = new Date();
      await db.update(issues).set({ executionRunId: consumer }).where(eq(issues.id, issueId));
      await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: now, finishedAt: now, errorCode: "workspace_busy",
        contextSnapshot: { ...queued.contextSnapshot, workspaceBusyDeferredWhileAssignee: true },
        resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false }, cancellation: {
          source: "control_plane", expected: true, initiator: { type: "system" }, reason: "Workspace in use", recordedAt: now.toISOString() } } })
        .where(eq(heartbeatRuns.id, consumer));
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, queued.wakeupRequestId!));
      const retry = await routes.heartbeat.scheduleBoundedRetry(consumer, { now, retryReason: "workspace_busy",
        wakeReason: "workspace_busy_retry", delayMs: 60_000, maxAttempts: 2 });
      expect(retry.outcome).toBe("scheduled");
      if (retry.outcome !== "scheduled") throw new Error("The saved click lost its workspace retry");
      consumer = retry.run.id;
      expect(await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: consumer,
        now: retry.run.scheduledRetryAt! })).toMatchObject({ outcome: "promoted" });
    }
    await processWorker();
    await free();
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(r => r.id !== runId && r.status === "succeeded" && r.contextSnapshot?.wakeReason !== "issue_disposition_repair"))
      .toMatchObject([{ id: consumer, stdoutExcerpt: expect.stringContaining("received") }]);
  });

  it("keeps a person's Retry distinct after claim but before reservation", async () => {
    const { issueId, runId, cap, worker, due, routes, wakes, runs, processWorker } = await pendingCap("claimed Retry");
    await release(runId);
    expect(await due()).toMatchObject({ outcome: "promoted" });
    let request: string | undefined, free: Awaited<ReturnType<typeof occupy>> | undefined;
    const execution = heartbeatService(db, { beforeRunAttempt: async id => {
      if (id !== cap.id) return;
      free = await occupy(worker);
      request = await routes.boardRetry(issueId, id, randomUUID());
      expect((await runs()).find(row => row.id === id)?.status).toBe("cancelled");
    } });
    await execution.resumeQueuedRunsForAgent(companyId, worker);
    await execution.drainActiveRunExecutions();
    expect(request).toBeDefined();
    expect((await wakes()).find(w => w.id === request)?.runId).not.toBe(cap.id);
    expect((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", errorCode: "pi_tool_call_limit_start_refused" });
    await processWorker();
    await free!();
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(r => r.contextSnapshot?.taskRetryRequestId === request)).toMatchObject([{ status: "succeeded" }]);
  });

  it.each(["configuration", "configuration at launch", "controller loss"])("a cap cannot escape through %s re-preparation", async order => {
    const { issueId, runId, cap, due, routes, runs } = await pendingCap(order);
    await release(runId);
    if (cap) {
      expect(await due()).toMatchObject({ outcome: "promoted" });
      await db.update(issues).set({ executionRunId: cap.id, checkoutRunId: cap.id }).where(eq(issues.id, issueId));
      const [current] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), executionStage: "preparing",
        runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } }).where(eq(heartbeatRuns.id, cap.id)).returning();
      if (order.startsWith("configuration")) {
        const claim = order === "configuration at launch" ? { leaseOwner: randomUUID(), attempt: 1 } : undefined;
        if (claim) {
          await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: randomUUID(),
            runnerInstanceId: randomUUID(), usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } })
            .where(eq(heartbeatRuns.id, cap.id));
          await db.insert(nativeRunFinalizations).values({ ...claim, companyId, issueId, runId: cap.id, phase: "observed" });
          expect(await parkConfigurationSupersession(db, current!, { beforeRunnerLaunch: true,
            claim: { ...claim, leaseOwner: randomUUID() } })).toBe("claim_lost");
          expect((await runs()).find(r => r.id === cap.id)?.resultJson?.startupCancellation).toBeUndefined();
        }
        const result = await parkConfigurationSupersession(db, current!, { beforeRunnerLaunch: Boolean(claim), claim });
        if (result === "parked") await requeueConfigurationSupersession(db, current!);
        else {
          expect(result).toBe("cap_withdrawn");
          await routes.heartbeat.cancelRun(cap.id, "Recovered durable native run cancellation", {
            nativeStopRecovery: { exitedBeforeDispatch: true },
          });
        }
      } else {
        await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "process_lost",
          resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, cap.id));
        await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, cap.wakeupRequestId!));
        const retry = await routes.heartbeat.scheduleBoundedRetry(cap.id, { now: new Date() });
        expect.soft(retry.outcome).toBe("not_scheduled");
      }
      expect.soft((await runs()).filter(r => ["scheduled_retry", "queued", "running"].includes(r.status))).toHaveLength(0);
    }
    const [restored] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(restored).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null,
      unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
    if (cap) expect(await taskInterruptionPresentation(db, restored!)).toMatchObject({ canRetry: true });
  });

  it.each(["approval", "board block", "person Retry", "reserved"])('an exited Runner cannot restart an unreserved cap: %s', async order => {
    const { issueId, worker, runId, cap, due, wakes, runs, routes, processWorker } = await pendingCap(`exit ${order}`);
    await release(runId);
    const reserved = order === "reserved";
    const action = order === "board block" ? "Wait for the release owner." : externalBlocker.unblockAction;
    if (cap) {
      expect(await due()).toMatchObject({ outcome: "promoted" });
      // The persisted exit proof seen by restart recovery, not a missing-event inference.
      await db.update(issues).set({ executionRunId: cap.id, checkoutRunId: cap.id }).where(eq(issues.id, issueId));
      const [failed] = await db.update(heartbeatRuns).set({ status: "failed", startedAt: new Date(), finishedAt: new Date(),
        runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure", responsibleUserId: userId,
        error: "runner_remote_process_identity_unavailable", resultJson: reserved ? { firstTurnDispatchCommitted: true } : {} })
        .where(eq(heartbeatRuns.id, cap.id)).returning();
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, failed!.wakeupRequestId!));
      await appendHeartbeatRunEvent(db, { companyId, runId: cap.id, agentId: worker, eventType: "native.remote_runner_recovery_failed",
        stream: "system", level: "warn", payload: { remoteRunnerRecovery: { stage: "process_verification",
          reason: "process_not_running", providerTurnIssued: reserved } } });
    }
    if (order === "approval") {
      const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
        requestedByAgentId: worker, payload: { title: "Proceed?" } }).returning();
      await issueApprovalService(db).link(issueId, approval!.id, { userId });
    }
    if (order === "board block") await issueService(db).updateForCompany(issueId, companyId,
      { status: "blocked", unblockDescriptor: { owner: "board", action } });
    if (cap) {
      const outcome = await requestInterruptedNativeTurnRetry(db, cap.id);
      if (reserved) {
        expect(outcome.requested).toBe(true);
        return;
      }
      expect.soft(outcome.requested).toBe(false);
    }
    expect.soft((await wakes()).filter(w => w.reason === "task_retry")).toHaveLength(0);
    expect.soft(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{
      status: "blocked", unblockDescriptor: { owner: "board", action }, executionRunId: null, checkoutRunId: null }]);
    if (order !== "person Retry") return;
    await processWorker();
    const request = await routes.boardRetry(issueId, cap?.id ?? runId, randomUUID());
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(r => r.contextSnapshot?.taskRetryRequestId === request)).toMatchObject([{ status: "succeeded" }]);
  });

  it.each(["Pi reopen", "controller loss"].flatMap(failure => ["person Retry", "board block", "reserved"].map(order =>
    ({ failure, order }))))("recovery after $failure respects cap reservation: $order", async ({ failure, order }) => {
    const { worker, issueId, runId, cap, due, runs, routes, processWorker } = await pendingCap(`${failure} ${order}`);
    await release(runId);
    const reserved = order === "reserved", crash = failure === "Pi reopen";
    const action = order === "board block" ? "A later board decision." : externalBlocker.unblockAction;
    if (cap) {
      expect(await due()).toMatchObject({ outcome: "promoted" });
      const sessionId = (await runs()).find(r => r.id === runId)!.nativeSessionId!;
      const identity = { companyId, issueId, agentId: worker, runId: cap.id, sessionId };
      const [task] = await db.update(issues).set({ executionRunId: cap.id, checkoutRunId: cap.id }).where(eq(issues.id, issueId)).returning();
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), errorCode: null, error: null,
        runtimeMode: "native", nativeIssueId: issueId, nativePhase: "observed", driverKind: "pi_rpc", nativeSessionId: sessionId,
        responsibleUserId: userId, resultJson: reserved ? { firstTurnDispatchCommitted: true } : {},
        runnerProfileJson: { sessionCheckpoint: { identity, sessionId: randomUUID(), providerSessionId: randomUUID() } } })
        .where(eq(heartbeatRuns.id, cap.id));
      if (crash) {
        // The failure and the saved pointer published before the disposition worker runs.
        const cause = "native_provider_process_crashed";
        const crashSession = await firstPiCrashSession(db, identity);
        expect(crashSession).not.toBeNull();
        await db.insert(agentTaskSessions).values({ companyId, agentId: worker, taskKey: issueId, adapterType: "paperclip_runner",
          sessionParamsJson: { sessionId }, lastRunId: cap.id });
        await db.update(heartbeatRuns).set({ status: "failed", errorCode: cause, error: "run.attach: thread/resume",
          nativePhase: "terminal_failure", finishedAt: new Date() }).where(eq(heartbeatRuns.id, cap.id));
        await db.insert(nativeRunFinalizations).values({ runId: cap.id, companyId, issueId, phase: "terminal_failure", failureCode: cause });
        await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
        await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause,
          fingerprint: cap.id, status: "active", ownerType: "system", returnOwnerAgentId: worker, nextAction: "Resume the session.",
          evidence: { runId: cap.id, crashSession, crashStatusVersion: task!.statusVersion, crashStatusDecisionId: task!.lastStatusDecisionId } });
      } else {
        await db.insert(nativeRunFinalizations).values({ runId: cap.id, companyId, issueId, phase: "observed", leaseOwner: randomUUID(),
          leaseExpiresAt: new Date(Date.now() - 180_000), controllerBootId: randomUUID(), controllerHostHash: "foreign-process-space",
          controllerPid: 2_000_000_001, controllerGeneration: 1 });
        expect(await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [cap.id] })).toMatchObject([
          { kind: "blocked", reason: "controller_process_space_unverified" }]);
      }
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, cap.id));
    }
    if (order === "board block") await issueService(db).updateForCompany(issueId, companyId,
      { status: "blocked", unblockDescriptor: { owner: "board", action } });
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = (await runs()).filter(r => r.id !== runId && r.id !== cap?.id);
    if (reserved) {
      expect(successors).toMatchObject([{ retryOfRunId: cap.id, contextSnapshot: { wakeReason: "issue_recovery_action_restored" } }]);
      return;
    }
    expect.soft(successors.map(r => r.contextSnapshot?.wakeReason)).toEqual([]);
    expect.soft(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{
      status: "blocked", unblockDescriptor: { owner: "board", action }, executionRunId: null, checkoutRunId: null }]);
    if (order !== "person Retry") return;
    await processWorker();
    const request = await routes.boardRetry(issueId, cap?.id ?? runId, randomUUID());
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(r => r.contextSnapshot?.taskRetryRequestId === request)).toMatchObject([{ status: "succeeded" }]);
  });

  it.each(["safe replacement", "materialize", "release", "provider reset", "quota monitor", "automatic admission",
    "previousRunId", "replacesStalledRunId", "recorded delivery", "held work"])(
    "no automatic successor of an unreserved cap through %s", async sink => {
      const { worker, issueId, runId, cap, due, runs, wakes } = await pendingCap(sink);
      await release(runId);
      if (cap) {
        expect(await due()).toMatchObject({ outcome: "promoted" });
        const cause = sink === "quota monitor" ? "provider_quota" : "native_provider_terminal_failed";
        const legacy = sink === "release";
        await db.update(issues).set({ executionRunId: legacy ? cap.id : null, checkoutRunId: legacy ? cap.id : null })
          .where(eq(issues.id, issueId));
        await db.update(heartbeatRuns).set({ status: "failed", startedAt: new Date(), finishedAt: new Date(), responsibleUserId: userId,
          errorCode: legacy ? "process_lost" : cause, error: "Stopped before turn", resultJson: {},
          ...(!legacy ? { runtimeMode: "native", nativeIssueId: issueId, nativePhase: "terminal_failure", driverKind: "pi_rpc" } : {}),
          runnerProfileJson: { recoveryEventInventoryVersion: 1, nativeExecutionInput: { provider: { kind: "pi_rpc" }, workspace: { cwd: process.cwd() } } } })
          .where(eq(heartbeatRuns.id, cap.id));
        await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, cap.id));
        const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
        if (sink === "release") await release(cap.id, { suppressImmediateRecovery: false });
        if (sink === "quota monitor") {
          const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
          await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).escalateStrandedAssignedIssue({ issue: issue!,
            previousStatus: "in_progress", latestRun: (await runs()).find(r => r.id === cap.id)!, recoveryCause: "provider_quota" });
        }
        if (sink === "materialize") await db.transaction(async tx => {
          await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
          expect.soft(await materializeNativeResumeRefusedContinuation({ tx: tx as unknown as typeof db, companyId, issueId,
            runId: cap.id, agentId: worker }, "session_state_incompatible")).toBeNull();
        });
        if (sink === "safe replacement") {
          await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: cap.id, phase: "terminal_failure", failureCode: cause,
            attempt: 1, failureDetail: { originalFailureCode: "native_provider_terminal_failed" } });
          await reconcileSafeNativeReplacements(db, new Date());
          await settleUnrecoverableExecutions(db, new Date());
          await deliverReconciledExecutions(db, heartbeat.wakeup);
        }
        if (sink === "provider reset") expect.soft((await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
          observedRunId: cap.id, idempotencyKey: randomUUID(), initiatedBy: "provider_limit_reset" })).accepted).toBe(false);
        if (sink === "automatic admission" || sink === "previousRunId" || sink === "replacesStalledRunId") {
          const key = sink === "automatic admission" ? "retryOfRunId" : sink;
          await heartbeat.wakeup(worker, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
            requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, [key]: cap.id } });
        }
        if (sink === "recorded delivery") {
          // Pending decision left by an older worker; delivery must revalidate its own source.
          await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause,
            fingerprint: cap.id, status: "resolved", outcome: "restored", ownerType: "system", returnOwnerAgentId: worker,
            nextAction: "Continue", evidence: { runId: cap.id, continuationDelivery: "pending",
              executionReconciliation: { runId: cap.id, providerStopped: true, actionOutcome: "not_performed", outcomeEvidence: "Previous run ended" },
              freshContinuation: { schema: "paperclip.fresh-continuation.v1", sourceRunId: cap.id, recordedAt: new Date().toISOString() } } });
          await deliverReconciledExecutions(db, heartbeat.wakeup);
          expect.soft((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0]!
            .evidence.continuationDelivery).toBe("invalidated");
        }
        if (sink === "held work") expect.soft(await ensureFreshContinuation(db, { companyId, runId: cap.id, trigger: "held_recovery" }))
          .toMatchObject({ kind: "person_owned" });
      }
      expect.soft((await runs()).filter(r => r.id !== runId && r.id !== cap?.id).map(r => r.status)).toEqual([]);
      expect.soft((await wakes()).filter(w => w.runId !== cap?.id && w.runId !== runId).map(w => w.reason)).toEqual([]);
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{
        status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } }]);
    });

  it.each(["workspace delivery", "workspace admission", "fresh insert", "other adjudication", "operator", "prior operator", "reserved"])(
    "cap predecessor decides a successor without a fresh marker: %s", async route => {
      const { worker, issueId, runId, cap, due, runs, wakes } = await pendingCap(route);
      await release(runId);
      const allowed = route === "operator" || route === "prior operator" || route === "reserved";
      if (cap) {
        expect(await due()).toMatchObject({ outcome: "promoted" });
        await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
          nativePhase: "terminal_failure", startedAt: new Date(), finishedAt: new Date(), responsibleUserId: userId,
          errorCode: "native_restart_recovery_blocked", resultJson: route === "reserved" ? { firstTurnDispatchCommitted: true } : {} })
          .where(eq(heartbeatRuns.id, cap.id));
        await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, cap.id));
        await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
        const decision = { runId: cap.id, providerStopped: true, actionOutcome: "completed", outcomeEvidence: "The source was stopped." } as const;
        const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
          cause: "native_continuation_requires_reconciliation", fingerprint: cap.id, status: "resolved", outcome: "restored",
          ownerType: "system", returnOwnerAgentId: worker, nextAction: "Continue", evidence: route === "operator" ? { runId: cap.id } : {
            runId: cap.id, continuationDelivery: "pending", executionReconciliation: { ...decision,
              actorId: "workspace-recovery", recordedAt: new Date().toISOString() } } }).returning();
        if (route === "operator") await markExecutionReconciliation(db, hold!, decision, userId);
        if (route === "prior operator" || route === "other adjudication") {
          // On older records the coordinator marker is run-wide. Only an
          // adjudication by a board identity on this action has authority.
          await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: cap.id, phase: "terminal_failure",
            failureDetail: { replacementDenied: "operator_reconciled" } });
          if (route === "prior operator") await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
            executionReconciliation: { ...decision, actorId: userId, recordedAt: new Date().toISOString() } } })
            .where(eq(issueRecoveryActions.id, hold!.id));
        }
        const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
        const payload = { issueId, recoveryActionId: hold!.id };
        const reason = "issue_recovery_action_restored", idempotencyKey = `execution-reconciliation:${hold!.id}`;
        const contextSnapshot = { ...payload, taskId: issueId, wakeReason: reason, source: "execution.reconciled",
          previousRunId: cap.id, retryOfRunId: cap.id, forceFreshSession: true };
        if (route === "fresh insert") await db.transaction(async tx => {
          await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
          const admit = createFreshIssueRunAdmission(createFreshIssueRunStore(tx, companyId));
          expect.soft(await admit({ receipt: { agentId: worker, source: "automation", triggerDetail: "system", reason, payload,
            requestedByActorType: "system", requestedByActorId: "execution-recovery", idempotencyKey }, contextSnapshot,
            issue: { id: issueId, assigneeAgentId: worker, isConversation: false }, ownsReconstructionContinuation: false,
            retryOfRunId: null, reconciledSourceRunId: cap.id, reconciledRestoreRetryCount: null, explicitContinuationRunId: null,
            continuationAttempt: 0, resolveResponsibleUserId: async () => userId, resolveSessionIdBefore: async () => null,
            recordContinuationDelivery: async () => {} })).toBeUndefined();
        });
        else if (route === "workspace admission") await heartbeat.wakeup(worker, { source: "automation", triggerDetail: "system",
          reason, payload, contextSnapshot, idempotencyKey, requestedByActorType: "system", requestedByActorId: "execution-recovery" });
        else {
          await deliverReconciledExecutions(db, heartbeat.wakeup);
          expect.soft((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0]!
            .evidence.continuationDelivery).toBe(allowed ? "delivered" : "invalidated");
        }
      }
      const successors = (await runs()).filter(r => r.id !== runId && r.id !== cap?.id);
      if (allowed) {
        expect(successors).toMatchObject([{ retryOfRunId: cap.id, contextSnapshot: { wakeReason: "issue_recovery_action_restored" } }]);
        return;
      }
      expect.soft(successors.map(r => r.status)).toEqual([]);
      expect.soft((await wakes()).filter(w => w.runId !== cap?.id && w.runId !== runId).map(w => w.reason)).toEqual([]);
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{
        status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } }]);
    });

  async function passOverAndSweep(worker: string, issueId: string, queuedId: string, sourceId?: string) {
    // The oldest queued run was passed over by five non-person starts after aging.
    const ago = (ms: number) => new Date(Date.now() - ms);
    if (sourceId) {
      await db.update(issues).set({ createdByUserId: null, createdByAgentId: agentId }).where(eq(issues.id, issueId));
      await db.update(heartbeatRuns).set({ createdAt: ago(7_300_000), finishedAt: ago(7_200_000) }).where(eq(heartbeatRuns.id, sourceId));
    }
    await db.update(heartbeatRuns).set({ createdAt: ago(6_000_000) }).where(eq(heartbeatRuns.id, queuedId));
    await db.insert(heartbeatRuns).values(Array.from({ length: 5 }, () => ({ companyId, agentId: worker, status: "succeeded",
      createdAt: ago(40_000), startedAt: ago(30_000), finishedAt: ago(20_000), contextSnapshot: {} })));
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const check = await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
    expect(check?.verdict).toMatchObject({ kind: "violation", reason: "queued_run_stalled", runId: queuedId });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queuedId))).toMatchObject([{ status: "cancelled" }]);
    return check?.outcome;
  }

  it("stalled queued sweep replaces an ordinary assignment", async () => {
    const worker = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: "Ordinary worker", status: "active", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Update the changelog", status: "in_progress",
      createdByAgentId: agentId, assigneeAgentId: worker, responsibleUserId: userId });
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const queued = await heartbeat.wakeup(worker, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      requestedByActorType: "agent", requestedByActorId: agentId, payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: null });
    expect(await passOverAndSweep(worker, issueId, queued!.id)).toBe("replaced_stalled_run");
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued"))))
      .toMatchObject([{ contextSnapshot: { previousRunId: queued!.id, replacesStalledRunId: queued!.id } }]);
  });

  it.each(["unreserved", "reserved"])("stalled queued sweep respects the cap reservation: %s", async order => {
    const { worker, issueId, runId, cap, due, runs, wakes } = await pendingCap(`stalled ${order}`);
    await release(runId);
    if (cap) {
      expect(await due()).toMatchObject({ outcome: "promoted" });
      if (order === "reserved") await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } })
        .where(eq(heartbeatRuns.id, cap.id));
      const outcome = await passOverAndSweep(worker, issueId, cap.id, runId);
      const replacements = (await runs()).filter(r => r.id !== runId && r.id !== cap.id);
      if (order === "reserved") {
        expect(outcome).toBe("replaced_stalled_run");
        expect(replacements).toMatchObject([{ status: "queued", contextSnapshot: { previousRunId: cap.id, replacesStalledRunId: cap.id } }]);
        return;
      }
      expect.soft(replacements.map(r => r.status)).toEqual([]);
      expect.soft(outcome).toBe("enqueue_refused");
    }
    expect.soft((await wakes()).filter(w => w.runId !== runId && w.runId !== cap?.id).map(w => w.reason)).toEqual([]);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "blocked",
      unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction }, executionRunId: null, checkoutRunId: null }]);
  });

  it.each(["already done", "completed again"])("dependency backstop respects the original native self-block: %s", async order => {
    const prerequisite = randomUUID(), later = order === "completed again";
    const { worker, issueId, runId, cap, due, runs, wakes } = await pendingCap(order, { projectLater: later, completedPrerequisite: prerequisite });
    // The stopped run has not finished tidying up for longer than its continuation waits.
    const longAgo = new Date(Date.now() - 31 * 60_000);
    if (later) await db.update(statusDecisions).set({ createdAt: longAgo, appliedAt: longAgo }).where(eq(statusDecisions.runId, runId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    if (later) {
      // Reopened and completed after the decision, while its run was still settling.
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, prerequisite));
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, prerequisite));
      if (cap) expect(await due()).toMatchObject({ outcome: "gate_suppressed" });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
    await release(runId);
    if (cap && !later) {
      expect(await due()).toMatchObject({ outcome: "promoted" });
      expect(await passOverAndSweep(worker, issueId, cap.id, runId)).toBe("enqueue_refused");
    }
    const [blocked] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(blocked).toMatchObject({ status: "blocked", assigneeAgentId: worker, executionRunId: null, checkoutRunId: null,
      unblockDescriptor: { owner: "board", action: later ? expect.stringContaining(externalBlocker.unblockAction) : externalBlocker.unblockAction } });
    expect.soft(blocked).toMatchObject({ statusVersion: 1, lastStatusDecisionId: decision!.id });
    expect.soft(blocked!.blockedTransitionAt!.getTime()).toBeGreaterThanOrEqual(decision!.createdAt.getTime());
    expect.soft(blocked!.blockedTransitionAt!.getTime()).toBeLessThanOrEqual(decision!.appliedAt!.getTime());
    expect.soft(await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.updated")))).toMatchObject([{ entityType: "issue", actorType: "system", actorId: "native-status-committer",
      agentId: null, runId, details: { source: "native_status_decision", assessmentId: decision!.assessmentId, decisionId: decision!.id,
        fromStatus: "in_progress", toStatus: "blocked", reasonCode: "native_agent_blocker_needs_person", effectCount: 2 } }]);
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    const check = () => heartbeat.reconcileResolvedDependencyWakes({ companyId, issueId });
    expect.soft(await check()).toMatchObject({ selfBlockedSkipped: later ? 0 : 1, healed: later ? 1 : 0 });
    expect.soft((await check()).healed).toBe(0);
    const expected = later ? ["issue_blockers_resolved"] : [];
    expect.soft((await wakes()).filter(w => w.runId !== cap?.id && w.runId !== runId).map(w => w.reason)).toEqual(expected);
    expect.soft((await runs()).filter(r => r.id !== cap?.id && r.id !== runId).map(r => r.contextSnapshot?.wakeReason)).toEqual(expected);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{
      status: "blocked", unblockDescriptor: blocked!.unblockDescriptor, blockedTransitionAt: blocked!.blockedTransitionAt }]);
  });

  it.each(["normal", "reusable lease"])("quiet cap continues once: %s", async order => {
    const { worker, runId, issueId, routes, cap, due, runs } = await pendingCap(order);
    await release(runId);
    if (order === "reusable lease") await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
      leasePolicy: "reuse_by_environment", status: "retained", cleanupStatus: "success", provider: "sandbox" });
    const free = await occupy(worker);
    expect(await due()).toMatchObject({ outcome: "promoted" });
    expect(await due()).toMatchObject({ outcome: "not_promoted" });
    expect((await runs()).find(row => row.id === cap.id)?.status).toBe("queued");
    await free();
    await finishAdmitted(issueId, worker, cap.id, async () => {});
    expect((await runs()).filter(r => r.id !== runId)).toMatchObject([{ id: cap.id, status: "succeeded",
      contextSnapshot: { livenessContinuationReason: CAP } }]);
  });

  describe.each(["board", "plugin-user", "plugin-peer", "chat", "email", "agent"])("before reservation: %s", route => {
    it.each(["scheduled", "queued", "Retry", "later", ...(route.startsWith("plugin") ? ["POST", "PATCH"] : []),
      ...(route === "email" || route === "chat" ? ["user first", "channel first"] : [])])("original admission: %s", async order => {
      const task = await pendingCap(`${route} ${order}`);
      const { worker, issueId, runId, cap, routes, due, wakes, runs } = task;
      await release(runId);
      const free = await occupy(worker);
      try {
        if (order === "queued" && cap) expect(await due()).toMatchObject({ outcome: "promoted" });
        const relay = () => routes.relay(issueId, "Send the release checklist.");
        const wanted: string[] = [];
        if (order === "user first") wanted.push(await relay());
        const first = route === "chat" || route === "email" ? (await routes.channel(issueId, route === "email")).commentId
          : route === "plugin-peer" || route === "agent" ? await routes.agentComment(issueId, route === "plugin-peer")
          : route === "board" ? await routes.boardInput(issueId, "POST") : await relay();
        wanted.push(first);
        await expect.poll(async () => (await wakes()).some(w => w.payload?.commentId === first ||
          (w.payload?._paperclipWakeContext as { wakeCommentId?: string })?.wakeCommentId === first || w.idempotencyKey?.startsWith("chat-inbound:"))).toBe(true);
        if (cap) {
          expect.soft((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", startedAt: null });
          expect.soft((await wakes()).filter(w => w.runId === cap.id && w.id !== cap.wakeupRequestId)).toEqual([]);
        }
        if (order === "later" || order === "channel first") wanted.push(await routes.relay(issueId, "Add the next step."));
        if (order === "POST" || order === "PATCH") {
          const second = await routes.boardInput(issueId, order);
          wanted.push(second);
          await expect.poll(async () => (await wakes()).some(w => w.payload?.commentId === second)).toBe(true);
        }
        if (order === "Retry") {
          const fresh = (await runs()).find(row => row.status === "queued" && row.id !== cap?.id);
          expect(fresh).toBeDefined();
          const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
            idempotencyKey: randomUUID(), observedRunId: fresh!.id });
          expect(retry.accepted).toBe(true);
          await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
        }
        // A run reading thread history is not proof of delivery, nor may
        // a relay substitute the board user for the actual author.
        const original = (await wakes()).find(w => w.payload?.commentId === first ||
          (w.payload?._paperclipWakeContext as { wakeCommentId?: string })?.wakeCommentId === first ||
          (route === "chat" && w.idempotencyKey?.startsWith("chat-inbound:")));
        await free();
        await runSaved(task, wanted);
        if (order === "scheduled" || order === "queued") {
          const [author] = await db.select().from(issueComments).where(eq(issueComments.id, first));
          const actor = route === "email" ? { requestedByActorType: "system", requestedByActorId: "agentmail" }
            : route === "plugin-peer" || route === "agent" ? { requestedByActorType: "agent", requestedByActorId: author!.authorAgentId }
            : { requestedByActorType: "user", requestedByActorId: userId };
          expect(original).toMatchObject({ companyId, agentId: worker, ...actor });
          const [delivered] = (await runs()).filter(r => r.status === "succeeded" && r.contextSnapshot?.wakeCommentId === first);
          // The POST can also wake via supersession. Its second receipt
          // must name the very same successful consumer, never the cap.
          const receipts = await wakes();
          const saved = receipts.find(w => w.id === original!.id);
          expect(saved).toMatchObject({ ...actor, companyId, agentId: worker, runId: delivered!.id });
          expect(route === "board" ? ["completed", "coalesced"] : ["completed"]).toContain(saved!.status);
          expect(receipts.find(w => w.id === delivered!.wakeupRequestId)).toMatchObject({ companyId, agentId: worker,
            runId: delivered!.id, status: "completed" });
        }
      } finally { await routes.close(); }
    });
  });

  it("takes the original Board route when the comment misses the cap commit", async () => {
    const worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: "Board race", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const free = await occupy(worker);
    const routes = capWakeRoutes(db, companyId, worker, userId);
    let id: string;
    const { issueId, retries, runId } = await capRun({ blocker: externalBlocker, refusedFinishes: "after",
      aroundFinalize: async (task, commit) => { id = await routes.boardRace(task, commit); } }, worker);
    await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, worker),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${id!}`))).length).toBe(1);
    if (retries.length) expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId)))
      .toMatchObject([{ status: "cancelled", startedAt: null }]);
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, worker));
    await free();
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id!] })).toEqual(new Set([id!]));
  });

  it("leaves the incoming peer wake with the running source before terminal projection", async () => {
    const task = await pendingCap("projection", { projectLater: true });
    const { issueId, runId, cap, routes, runs, processWorker } = task;
    const id = await routes.agentComment(issueId, true);
    if (cap) expect.soft((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", startedAt: null });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await processWorker();
    await release(runId);
    await runSaved(task, [id]);
  });

  it.each(["workspace_busy", "ai_connection_busy", "agent_directory_busy"])("hands a pre-provider %s back to the board without a replacement", async reason => {
    const { issueId, runId, cap, due, runs, routes, processWorker } = await pendingCap(reason);
    await release(runId);
    expect(await due()).toMatchObject({ outcome: "promoted" });
    const now = new Date();
    await db.update(issues).set({ executionRunId: cap.id, checkoutRunId: cap.id }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: now, finishedAt: now, errorCode: reason,
      resultJson: { executionRecovery: { kind: reason === "workspace_busy" ? "workspace_wait" :
        reason === "ai_connection_busy" ? "ai_connection_wait" : "agent_directory_wait", providerWorkStarted: false },
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "Waiting for the shared resource", recordedAt: now.toISOString() } } }).where(eq(heartbeatRuns.id, cap.id));
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, cap.wakeupRequestId!));
    const scheduled = await routes.heartbeat.scheduleBoundedRetry(cap.id, { now, retryReason: reason, wakeReason: `${reason}_retry`,
      delayMs: 60_000, maxAttempts: 1, preserveWakeContext: reason === "agent_directory_busy" });
    expect.soft(scheduled.outcome).toBe("not_scheduled");
    expect.soft((await runs()).filter(r => r.retryOfRunId === cap.id)).toEqual([]);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
    expect(await taskInterruptionPresentation(db, issue!)).toMatchObject({ canRetry: true, observedRunId: cap.id });
    await processWorker();
    const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: cap.id });
    expect(retry.accepted).toBe(true);
    await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
    await routes.heartbeat.drainActiveRunExecutions();
    expect((await runs()).filter(r => r.contextSnapshot?.taskRetryRequestId === retry.requestId)).toMatchObject([{ status: "succeeded" }]);
  });

  it.each(["person", "peer", "email"])("withdraws a claimed cap before reservation on %s input", async kind => {
    const task = await pendingCap(`opening ${kind}`);
    const { issueId, runId, cap, routes, due, runs, wakes, worker } = task;
    await release(runId);
    expect(await due()).toMatchObject({ outcome: "promoted" });
    let id: string | undefined, free: Awaited<ReturnType<typeof occupy>> | undefined;
    const execution = heartbeatService(db, { beforeRunAttempt: async runId => {
      if (runId !== cap.id) return;
      free = await occupy(worker);
      id = kind === "person" ? await routes.relay(issueId, "Add a checklist.")
        : kind === "peer" ? await routes.agentComment(issueId, true) : (await routes.channel(issueId, true)).commentId;
      expect((await runs()).find(r => r.id === cap.id)?.status).toBe("cancelled");
    } });
    await execution.resumeQueuedRunsForAgent(companyId, worker);
    await execution.drainActiveRunExecutions();
    expect(id).toBeDefined();
    expect((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", errorCode: "pi_tool_call_limit_start_refused" });
    expect((await wakes()).filter(w => w.runId === cap.id)).toMatchObject([{ id: cap.wakeupRequestId, status: "cancelled" }]);
    expect(await db.select().from(issues).where(eq(issues.id, issueId)))
      .toMatchObject([{ status: "in_progress", executionRunId: null, checkoutRunId: null }]);
    expect((await runs()).filter(r => r.status === "queued")).toHaveLength(1);
    await free!();
    await runSaved(task, [id!]);
  });

  it.each(["peer", "email", "person"])("after reservation ordinary Done handles a waiting %s message", async kind => {
    const { worker, issueId, cap, routes, due, runId, wakes, runs } = await pendingCap(`accepted ${kind}`);
    await release(runId);
    const free = await occupy(worker);
    if (cap) expect(await due()).toMatchObject({ outcome: "promoted" });
    else {
      // On the comparison base the same cap report waits on the board.
      const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId: runId });
      expect(retry.accepted).toBe(true);
      await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
    }
    const active = (await runs()).find(r => r.status === "queued")!;
    await free();
    let id: string;
    await finishAdmitted(issueId, worker, active.id, async () => {
      id = kind === "person" ? await routes.relay(issueId, "Please include the checklist.")
        : kind === "peer" ? await routes.agentComment(issueId, true) : (await routes.channel(issueId, true)).commentId;
      expect((await wakes()).find(w => w.payload?.commentId === id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });
    if (kind === "person") {
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "todo" }]);
      await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
        args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, worker));
      await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
      await routes.heartbeat.drainActiveRunExecutions();
      expect((await runs()).filter(row => row.contextSnapshot?.wakeCommentId === id!)).toMatchObject([{ status: "succeeded" }]);
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id!] })).toEqual(new Set([id!]));
      return;
    }
    expect((await wakes()).find(w => w.payload?.commentId === id!)).toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id!] })).toEqual(new Set());
    // There is no post-Done delivery owner to clear or terminalize, including
    // before submission or between workspace cancellation and rescheduling.
    await routes.heartbeat.sweepStaleIssueLocks({ companyId, issueId });
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done", executionRunId: null, checkoutRunId: null }]);
    expect((await runs()).map(row => row.id).sort()).toEqual([runId, active.id].sort());
  });

  it.each(["live", "orphan", "orphan swept"].flatMap(order => ["done later", "never done"].map(end => [order, end] as const)))(
    "waits for %s cleanup with the same continuation: %s", async (order, end) => {
    const { worker, issueId, runId, cap, due, routes, runs, processWorker } = await pendingCap(`${order} ${end}`, { orphaned: order !== "live", projectLater: order === "live" });
    if (order === "orphan swept") await routes.heartbeat.sweepStaleIssueLocks({ companyId, issueId });
    const attempt = async () => (await runs()).find(row => row.id === cap.id)!;
    for (let sweep = 1; sweep <= 2; sweep++) {
      expect(await due(sweep * 60_000)).toMatchObject({ outcome: "not_promoted" });
      expect(await attempt()).toMatchObject({ status: "scheduled_retry", startedAt: null, scheduledRetryAttempt: cap.scheduledRetryAttempt });
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "in_progress", unblockDescriptor: null }]);
    }
    expect((await attempt()).scheduledRetryAt!.getTime()).toBeGreaterThan(cap.scheduledRetryAt!.getTime());
    if (end === "done later") {
      if (order === "live") await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      // What the finished clean-up leaves behind: no owner's token, and the task let go.
      else await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'nativeWorkspaceFinalizationOwner'` }).where(eq(heartbeatRuns.id, runId));
      await release(runId);
      expect(await due(300_000)).toMatchObject({ outcome: "promoted" });
      await finishAdmitted(issueId, worker, cap.id, async () => {});
      expect((await runs()).filter(row => row.id !== runId)).toMatchObject([{ id: cap.id, status: "succeeded" }]);
      return;
    }
    await db.update(statusDecisions).set({ appliedAt: new Date(Date.now() - 31 * 60_000) }).where(eq(statusDecisions.runId, runId));
    expect(await due(31 * 60_000)).toMatchObject({ outcome: "gate_suppressed" });
    expect(await attempt()).toMatchObject({ status: "cancelled", startedAt: null });
    if (order === "live") {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await release(runId);
    }
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    // The reason in words, and what the stopped run itself had asked for.
    expect(task!.unblockDescriptor!.action).toMatch(/^The run before stopped at a limit, and its clean-up did not finish within 30 minutes\./);
    expect(task!.unblockDescriptor!.action).toContain(externalBlocker.unblockAction);
    expect(await taskInterruptionPresentation(db, task!)).toMatchObject({ canRetry: true });
    if (order === "live") {
      await processWorker();
      const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId: cap.id });
      expect(retry.accepted).toBe(true);
      await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
      await routes.heartbeat.drainActiveRunExecutions();
      expect((await runs()).filter(r => r.contextSnapshot?.taskRetryRequestId === retry.requestId)).toMatchObject([{ status: "succeeded" }]);
    }
  });

  it.each(["a retry queued before the cap", "a retry queued after the cap", "a timer's wake queued before the cap",
    "a retry queued before the cap, timer cleared"])(
    "a waiting run that takes the task over after the cap keeps its timer: %s", async order => {
      const { issueId, worker, runId, cap, due, runs, routes } = await pendingCap(`took over ${order}`);
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 3 } } }).where(eq(agents.id, worker));
      const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
      const context = { issueId, taskId: issueId, taskKey: issueId }, retry = order.startsWith("a retry");
      const at = (ms: number) => new Date(cap.createdAt.getTime() + ms);
      // The run waited in the queue while the capped run worked: the automatic retry of an earlier failed start, or a due timer's wake.
      const [failed] = retry ? await db.insert(heartbeatRuns).values({ companyId, agentId: worker, issueId, status: "failed", errorCode: "setup_failed",
        createdAt: at(-7_200_000), startedAt: at(-7_200_000), finishedAt: at(-7_100_000), contextSnapshot: context }).returning() : [];
      const reason = failed ? "transient_failure_retry" : "issue_monitor_due";
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: worker, source: "automation", triggerDetail: "system",
        reason, status: "queued", requestedByActorType: "system", payload: { issueId } }).returning();
      const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, issueId, status: "queued", invocationSource: "automation",
        triggerDetail: "system", responsibleUserId: userId, wakeupRequestId: wake!.id, createdAt: at(order.includes("after") ? 1 : -540_000),
        ...(failed ? { retryOfRunId: failed.id, scheduledRetryReason: "transient_failure", scheduledRetryAttempt: 1 } : {}),
        contextSnapshot: { ...context, wakeReason: reason, ...(failed ? { retryReason: "transient_failure", retryOfRunId: failed.id } : { source: "issue.monitor" }) } }).returning();
      await db.update(agentWakeupRequests).set({ runId: other!.id }).where(eq(agentWakeupRequests.id, wake!.id));
      await release(runId);
      // The continuation stands down without a start, from the queue or already when it falls due.
      if (retry) expect(await due()).toMatchObject({ outcome: "promoted" });
      await finishWithTimer(issueId, worker, other!.id, async () => {
        if (retry) await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
        else expect(await due()).toMatchObject({ outcome: "gate_suppressed" });
        expect((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", startedAt: null });
        expect(await task()).toMatchObject({ status: "in_progress", executionRunId: other!.id });
      });
      if (order.endsWith("timer cleared")) await db.update(issues).set({ monitorNextCheckAt: null, executionPolicy: null }).where(eq(issues.id, issueId));
      await routes.heartbeat.reconcileStrandedAssignedIssues();
      const feed = await attentionService(db).list(companyId, { userId, view: "all" });
      const cards = feed.items.filter(item => item.subject.id === issueId && item.dedupKey.startsWith("blocked-owner:"));
      if (order.endsWith("timer cleared")) {
        // Nothing would wake the task any more, so the capped run's own block still reaches the board.
        expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
        expect(cards).toHaveLength(1);
      } else {
        expect.soft(cards).toHaveLength(0);
        expect(await task()).toMatchObject({ status: "in_progress", unblockDescriptor: null, monitorNextCheckAt: expect.any(Date) });
      }
    }, 180_000);

  it.each(["wake on demand off", "manager terminated", "task paused", "waiting for another task"])(
    "a refused start after another run set the timer restores the original ask: %s", async reason => {
      // PostgreSQL dates the queued run at the start of its transaction. It waits behind the capped run
      // but predates the planned continuation, so recovery will still see the continuation last.
      const { task, other } = await db.transaction(async tx => {
        const task = await pendingCap(reason);
        const { worker, issueId } = task;
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        const queue = createFreshIssueRunStore(tx, companyId);
        const wakeReason = "issue_blockers_resolved";
        const wake = await queue.saveReceipt({ kind: "insert", seed: { agentId: worker, source: "automation", triggerDetail: "system",
          reason: wakeReason, payload: { issueId }, requestedByActorType: "system", requestedByActorId: null, idempotencyKey: null } });
        const other = await queue.insertQueuedRun({ agentId: worker, scopeKind: "issue", issueId, invocationSource: "automation",
          triggerDetail: "system", responsibleUserId: userId, wakeupRequestId: wake!.id, retryOfRunId: null, sessionIdBefore: null,
          continuationAttempt: 0, contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason } });
        await queue.bindReceipts({ wakeId: wake!.id, runId: other.id });
        return { task, other };
      });
      const { worker, issueId, runId, cap, due, runs, routes } = task;
      expect(other.createdAt.getTime()).toBeLessThan(cap.createdAt.getTime());
      await release(runId);
      await finishWithTimer(issueId, worker, other.id, async () => {});
      const tasks = issueService(db);
      expect(await tasks.getById(issueId)).toMatchObject({ status: "in_progress", monitorNextCheckAt: expect.any(Date) });
      expect((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "scheduled_retry" });

      const refuseStart = async () => {
        const roster = agentService(db);
        if (reason === "wake on demand off") {
          const setWake = (wakeOnDemand: boolean) => roster.update(worker, { runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand } } });
          await setWake(false);
          return () => setWake(true);
        }
        if (reason === "manager terminated") {
          await roster.update(worker, { reportsTo: agentId });
          // The termination route would itself withdraw the scheduled run before the gate sees it.
          const setManager = (status: string) => db.update(agents).set({ status }).where(eq(agents.id, agentId));
          await setManager("terminated");
          return () => setManager("active");
        }
        if (reason === "task paused") {
          const tree = issueTreeControlService(db), actor = { actorType: "user" as const, actorId: userId };
          const { hold } = await tree.createHold(companyId, issueId, { mode: "pause", actor });
          return () => tree.releaseHold(companyId, issueId, hold.id, { actor });
        }
        const prerequisite = await tasks.create(companyId, { title: "Check the release notes", status: "in_progress",
          assigneeUserId: userId, createdByUserId: userId });
        await tasks.update(issueId, { blockedByIssueIds: [prerequisite.id], actorUserId: userId });
        return () => tasks.update(issueId, { blockedByIssueIds: [], actorUserId: userId });
      };
      const lift = await refuseStart();
      const recover = () => routes.heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      try {
        expect(await due()).toMatchObject({ outcome: "gate_suppressed" });
        await recover();
      } finally {
        await lift();
      }
      await recover();

      expect.soft((await runs()).find(r => r.id === cap.id)).toMatchObject({
        status: "cancelled", startedAt: null, errorCode: "pi_tool_call_limit_start_refused" });
      expect.soft(await tasks.getById(issueId)).toMatchObject({ status: "blocked",
        unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
      expect.soft(await getExecutionBlocker(db, companyId, issueId, { recoveryHoldOnly: true })).toBeNull();
      const feed = await attentionService(db).list(companyId, { userId, view: "mine" });
      expect(feed.items.filter(item => item.subject.id === issueId && item.dedupKey.startsWith("blocked-owner:")))
        .toMatchObject([{ whyNow: externalBlocker.unblockAction }]);
    }, 180_000);

  /** A native run that takes the task, sets the task's timer and ends waiting for it. */
  async function finishWithTimer(issueId: string, worker: string, runId: string, duringTurn: () => Promise<void>) {
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256 }).where(eq(heartbeatRuns.id, runId));
    await issueService(db).checkout(issueId, worker, ["todo", "blocked", "in_progress"], runId);
    const identity = { companyId, issueId, agentId: worker, runId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "cap-timer" });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, runId));
    await duringTurn();
    const nextCheckAt = new Date(Date.now() + 60_000_000);
    await issueService(db).update(issueId, { monitorNextCheckAt: nextCheckAt, monitorScheduledBy: "assignee",
      executionPolicy: { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Read the answer.", scheduledBy: "assignee" } } });
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded", summary: "Asked; the next look is tomorrow.",
      completionClaim: { contractRevision: CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
        remainingWork: [{ description: "Read the answer", blocksCompletion: true }] }, evidence: [], verification: [], attentionRequests: [],
      continuation: { kind: "monitor", idempotencyKey: `${runId}:monitor`, summary: "Wait for the scheduled check." } } as PrpStructuredRunResult;
    await port.completeRun({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" },
      turnId: `turn-${runId}`, callerResultId: `${runId}:result` });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toMatchObject([{ fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "scheduled_monitor_waiting" }]);
    await release(runId);
  }

  it("masks the original action on the restored task and board card", async () => {
    const sentinel = `synthetic-${randomUUID()}`;
    const { issueId, retries } = await capRun({ blocker: { ...externalBlocker,
      unblockAction: `Check the release. Authorization: Bearer ${sentinel}` }, refusedFinishes: "after", projectLater: true });
    const cap = retries[0]!;
    // An approval is a person's to give, so the task goes back to the board.
    const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", requestedByAgentId: agentId,
      status: "pending", payload: { title: "Proceed?" } }).returning();
    await issueApprovalService(db).link(issueId, approval!.id, { userId });
    expect(await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: cap.id,
      now: cap.scheduledRetryAt! })).toMatchObject({ outcome: "gate_suppressed" });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(task?.unblockDescriptor?.action).toContain("***REDACTED***");
    const feed = await attentionService(db).list(companyId, { userId, view: "all" });
    const cards = feed.items.filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issueId);
    expect(cards.filter(card => card.dedupKey.startsWith("blocked-owner:"))).toHaveLength(1);
    expect(JSON.stringify([task?.unblockDescriptor, cards]).includes(sentinel)).toBe(false);
  });

  it("waits while its predecessor has pending lease cleanup without issue locks, then continues", async () => {
    const { issueId, runId, cap, due, runs } = await pendingCap("cleanup");
    await release(runId);
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, provider: "sandbox",
      leasePolicy: "ephemeral", status: "pending_cleanup", cleanupStatus: "failed", releasedAt: new Date() }).returning();
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ executionRunId: null, checkoutRunId: null }]);
    expect.soft(await due()).toMatchObject({ outcome: "not_promoted" });
    expect.soft(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "in_progress", unblockDescriptor: null }]);
    expect((await runs()).find(row => row.id === cap.id)).toMatchObject({ status: "scheduled_retry", startedAt: null });
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success" }).where(eq(environmentLeases.id, lease!.id));
    expect(await due(60_000)).toMatchObject({ outcome: "promoted" });
  });

  it("puts the queued cap back to wait if a retained lease needs cleanup before claim", async () => {
    const { issueId, worker, runId, cap, due, runs, routes } = await pendingCap("late cleanup");
    await release(runId);
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
      leasePolicy: "reuse_by_environment", status: "retained", cleanupStatus: "success", provider: "sandbox" }).returning();
    expect(await due()).toMatchObject({ outcome: "promoted" });
    await db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed", releasedAt: new Date() })
      .where(eq(environmentLeases.id, lease!.id));
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    expect.soft((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "scheduled_retry", startedAt: null });
    expect.soft(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "in_progress", unblockDescriptor: null }]);
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success" }).where(eq(environmentLeases.id, lease!.id));
    expect(await due(60_000)).toMatchObject({ outcome: "promoted" });
  });

  it("does not commit a review wait after dismissal between arbitration and commit", async () => {
    const id = randomUUID();
    const key = `dismiss_${id.replaceAll("-", "")}`;
    const { issue, decision, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", beforeFinalize: async (task, runId) => {
      await db.insert(issueThreadInteractions).values({ id, companyId, issueId: task, sourceRunId: runId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only", title: "Choose format",
        createdAt: new Date("2026-01-01T12:00:00Z"), payload: { version: 1, supersedeOnUserComment: false,
          questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
            options: [{ id: "text", label: "Text" }] }] } });
      await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: userId,
        body: "Check the release notes.", createdAt: new Date("2026-01-01T12:01:00Z") });
    }, aroundFinalize: async (task, commit) => {
      await db.execute(sql.raw(`create function ${key}() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(hashtextextended('${key}', 0)); return NEW; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${key} after update of phase on native_run_finalizations for each row
          when (NEW.issue_id = '${task}' and NEW.phase = 'arbitrating') execute function ${key}()`));
        let finishing: Promise<void> | undefined;
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
          finishing = commit();
          await expect.poll(async () => (await tx.execute(sql`select pending.pid from pg_locks pending join pg_locks holder
            using (locktype, database, classid, objid, objsubid) where holder.pid = pg_backend_pid() and holder.granted
            and not pending.granted and pending.locktype = 'advisory'`)).length, { timeout: 10_000 }).toBe(1);
          await issueThreadInteractionService(db).dismissInteraction({ companyId, id: task }, id, { userId }, async dbTx => {
            expect(await enqueueOwnQuestionDismissalWake(dbTx, { companyId, issueId: task, interactionId: id })).toBeNull();
          });
        });
        await finishing;
      } finally {
        await db.execute(sql.raw(`drop trigger if exists ${key} on native_run_finalizations`));
        await db.execute(sql.raw(`drop function if exists ${key}()`));
      }
    } });
    expect.soft(decision.reasonCode).not.toBe("own_question_unanswered");
    expect.soft(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true });
    expect.soft(retries).toHaveLength(0);
    expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
  });

  it.each(["blocked", "done", "reassigned", "other checkout", "Stop"])("honors %s while the cap predecessor is settling", async change => {
    const { issueId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after" });
    const cap = retries[0]!;
    if (change === "blocked" || change === "done") await db.update(issues).set({ status: change }).where(eq(issues.id, issueId));
    if (change === "reassigned") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: userId }).where(eq(issues.id, issueId));
    if (change === "other checkout") {
      const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" }).returning();
      await db.update(issues).set({ checkoutRunId: other!.id }).where(eq(issues.id, issueId));
    }
    if (change === "Stop") await db.update(heartbeatRuns).set({ resultJson: { startupCancellation: { requestedByUserId: userId } } })
      .where(eq(heartbeatRuns.id, cap.id));
    const outcome = await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: cap.id, now: cap.scheduledRetryAt! });
    if (change === "done") {
      expect(outcome).toMatchObject({ outcome: "gate_suppressed" });
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done", unblockDescriptor: null }]);
      return;
    }
    expect(outcome).toMatchObject(change === "Stop" ? { outcome: "not_promoted" } : { outcome: "gate_suppressed",
      errorCode: change === "blocked" ? "issue_blocked" : change === "reassigned" ? "issue_reassigned" : "issue_execution_lock_changed" });
  });

  it("offers a working Retry after an external cap block exhausts its continuations", async () => {
    const { issue, issueId, runId, decision } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", priorContinuations: 3 });
    expect(decision.reasonCode).toBe("pi_tool_call_limit_continuation_exhausted");
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true, observedRunId: runId, userAction: "unblock" });
    const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: runId });
    expect(receipt).toMatchObject({ accepted: true, stale: false });
    const [worker] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('new budget')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    try {
      const heartbeat = heartbeatService(db);
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
      await heartbeat.drainActiveRunExecutions();
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      expect(runs.filter(row => row.contextSnapshot?.taskRetryRequestId === receipt.requestId))
        .toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("new budget") }]);
    } finally {
      await db.update(agents).set({ adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig }).where(eq(agents.id, agentId));
    }
  });

  it("gives the board a plain reason once the continuations are used up", async () => {
    const { decision, retries, issue } = await capRun({ blocker: selfBlocker, priorContinuations: 3 });
    expect(decision).toMatchObject({ reasonCode: "pi_tool_call_limit_continuation_exhausted", toStatus: "blocked" });
    expect(issue.status).toBe("blocked");
    expect(JSON.stringify(issue.unblockDescriptor)).toContain("The task needed more than 4 runs at the per-run tool-call limit.");
    expect(retries).toHaveLength(0);
  }, 120_000);

  // The server's own start of a run, up to the hand-off to the Runner: there the previous run's Runner on the
  // reused box cannot be retired. The next attempt of an ordinary run then takes a fresh box by itself.
  it.each(["an ordinary retry", "quiet", "person Retry", "blocked while it waits", "blocked as its session opens",
    "approval as its session opens", "blocked during the start", "second start fails too", "second start fails too, then blocked",
    "second start fails too, then approval"])(
    "gives a cap continuation that only its old box stopped the same second try: %s", async order => {
      // The automatic run brake counts failed starts across all workers in a company.
      const companyId = randomUUID();
      await seedCompany({ id: companyId, issuePrefix: `BOX${companyId.replaceAll("-", "").toUpperCase()}` });
      const { worker, issueId, runId, cap, due, routes, wakes, runs, processWorker } = await pendingCap(`old box, ${order}`, { companyId });
      await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "anthropic/claude-opus-5-5" } }).where(eq(agents.id, worker));
      await release(runId, { companyId });
      const box = { companyId, issueId, provider: "sandbox", leasePolicy: "reuse_by_environment", providerLeaseId: `box-${worker}` };
      await db.insert(environmentLeases).values({ ...box, heartbeatRunId: runId, status: "retained", cleanupStatus: "success" });
      if (order === "an ordinary retry") await db.update(heartbeatRuns).set({ scheduledRetryReason: "transient_failure",
        contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "transient_failure_retry" } }).where(eq(heartbeatRuns.id, cap.id));
      const block = () => issueService(db).updateForCompany(issueId, companyId,
        { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the release owner." } });
      const linkApproval = async () => {
        const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: worker, payload: { title: "Proceed?" } }).returning();
        await issueApprovalService(db).link(issueId, approval!.id, { userId });
      };
      expect(await due()).toMatchObject({ outcome: "promoted" });
      let previous: string = runId;
      const starting = heartbeatService(db, { beforeRunAttempt: async id => {
        await db.insert(environmentLeases).values({ ...box, heartbeatRunId: id, status: "active" });
        if (order === "blocked during the start") await block();
      }, nativeSessionBackendFactory: () => {
        throw new NativePredecessorRetirementUnprovenError(previous, box.providerLeaseId, new Error("the transfer was refused"));
      } });
      await starting.resumeQueuedRunsForAgent(companyId, worker);
      await starting.drainActiveRunExecutions();
      const later = async () => (await runs()).filter(row => ![runId, cap.id].includes(row.id));
      const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
      const cards = async () => (await attentionService(db).list(companyId, { userId, view: "all" })).items
        .filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issueId);
      if (order === "blocked during the start") {
        expect(await later()).toEqual([]);
        expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the release owner." } });
        return;
      }
      expect((await runs()).find(row => row.id === cap.id)).toMatchObject({ status: "failed",
        resultJson: { failureCause: "native_predecessor_retirement_unproven", predecessorRetirementFallback: { providerWorkStarted: false } } });
      expect.soft(await cards()).toEqual([]);
      expect.soft(await task()).toMatchObject({ status: "in_progress", unblockDescriptor: null });
      const [second] = await later();
      expect(second).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "interrupted_preparation", retryOfRunId: cap.id });
      if (order === "an ordinary retry") return;
      // The second try spends no new continuation and forgets none.
      expect(second!.contextSnapshot).toMatchObject({ livenessContinuationReason: CAP, executionRetryAccounting: { toolCallLimitContinuations: 1 } });
      // The box's provider has settled the failed start's hold on it; this fixture has no provider.
      await db.update(environmentLeases).set({ status: "retained", cleanupStatus: "success" }).where(and(
        eq(environmentLeases.heartbeatRunId, cap.id), eq(environmentLeases.provider, "sandbox")));
      if (order.startsWith("second start fails too")) {
        previous = cap.id;
        await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: second!.id, now: second!.scheduledRetryAt! });
        await starting.resumeQueuedRunsForAgent(companyId, worker);
        await starting.drainActiveRunExecutions();
        await db.update(environmentLeases).set({ status: "retained", cleanupStatus: "success" }).where(and(
          eq(environmentLeases.heartbeatRunId, second!.id), eq(environmentLeases.provider, "sandbox")));
        await processWorker();
        // Recovery decides while the agent's only place is taken. The task changes before that place is free again.
        const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, responsibleUserId: userId,
          status: "running", startedAt: new Date(), contextSnapshot: {} }).returning();
        const recover = async (now: Date) => {
          await reconcileSafeNativeReplacements(db, now);
          await settleUnrecoverableExecutions(db, now);
          await continueHeldExecutions(db, now);
          await deliverReconciledExecutions(db, routes.heartbeat.wakeup);
        };
        await recover(new Date());
        if (order.endsWith("then blocked")) await block();
        if (order.endsWith("then approval")) await linkApproval();
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
        await recover(new Date(Date.now() + 600_000));
        await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
        await routes.heartbeat.drainActiveRunExecutions();
        expect.soft((await later()).map(row => [row.id, row.status])).toEqual([[second!.id, "failed"]]);
        expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
          action: order.endsWith("then blocked") ? "Wait for the release owner." : externalBlocker.unblockAction } });
        return;
      }
      if (!order.endsWith("as its session opens")) await processWorker();
      if (order === "blocked while it waits") await block();
      const request = order === "person Retry" ? await routes.boardRetry(issueId, second!.id, randomUUID()) : null;
      await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: second!.id, now: second!.scheduledRetryAt! });
      const ended = async () => (await later()).find(row => row.id === second!.id);
      if (order.endsWith("as its session opens")) {
        // The task changes while the box is ready and the session opens, before the turn is reserved.
        const turns: string[] = [];
        const opening = heartbeatService(db, { nativeSessionBackendFactory: ({ binding, session: { normalizedSessionId } }) => {
          const identity = { ...binding, sessionId: normalizedSessionId! };
          const capabilities = { steering: false, goals: false, threadLineage: false } as never;
          return { descriptor: async () => ({ kind: "runner", name: "opening", version: "1", capabilities,
              runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }) as never,
            openSession: async () => {
              if (order.startsWith("blocked")) await block();
              else await linkApproval();
              return { identity: () => identity, capabilities: async () => capabilities,
                events: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => ({ done: true, value: undefined }) }) }),
                startTurn: async () => { turns.push(binding.runId); return { turnId: "turn-1" }; }, steer: async () => {}, interrupt: async () => {},
                snapshot: async () => ({ identity, sessionId: identity.sessionId, backendKind: "mock" }), result: async () => null,
                cancel: () => ({ settled: Promise.resolve() }), close: async () => {} } as never;
            } };
        } });
        await opening.resumeQueuedRunsForAgent(companyId, worker);
        await opening.drainActiveRunExecutions();
        expect(turns).toEqual([]);
        expect(await ended()).toMatchObject({ status: "cancelled", errorCode: "pi_tool_call_limit_start_refused" });
        expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
          action: order.startsWith("blocked") ? "Wait for the release owner." : externalBlocker.unblockAction } });
        return;
      }
      await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
      await routes.heartbeat.drainActiveRunExecutions();
      if (order === "blocked while it waits") {
        expect(await later()).toMatchObject([{ id: second!.id, status: "cancelled", startedAt: null }]);
        expect(await task()).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the release owner." } });
        return;
      }
      // Exactly one run starts. A person's Retry gets its own run, and the waiting second try stands down for it.
      if (request) {
        expect(await ended()).toMatchObject({ status: "cancelled", startedAt: null });
        expect((await wakes()).find(row => row.id === request)?.runId).not.toBe(second!.id);
      }
      const started = (await later()).filter(row => row.startedAt).sort((x, y) => x.startedAt!.getTime() - y.startedAt!.getTime());
      expect(started[0]).toMatchObject({ status: "succeeded", ...(request ? {} : { id: second!.id }) });
      if (request) expect(started[0]!.contextSnapshot).toMatchObject({ taskRetryRequestId: request });
      // The bare process leaves the task open, so its ordinary follow-ups come only after that run has ended.
      expect(started.slice(1).every(row => row.startedAt! >= started[0]!.finishedAt!)).toBe(true);
    }, 120_000);
});
