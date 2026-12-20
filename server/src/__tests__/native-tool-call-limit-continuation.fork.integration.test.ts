// test-budget:allow-standalone-db: fork-only caught RED for the fork's tool-call cap continuation (the Pi driver's per-run tool-call cap); the owning finalizer suites are upstream files that fork cases may not extend
// Fork: when the Pi driver's per-run tool-call cap stops a run, Paperclip continues the task itself on the same task
// session, as it does for the Runner's receipt limit, instead of binding the agent's block on its own limit to the board.
// Real PostgreSQL, the real control-plane port (the Runner's notice and the run result are appended through it), the
// real finalizer, arbiter and committer; nothing is mocked.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issueComments, issues, issueThreadInteractions, statusDecisions } from "@paperclipai/db";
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
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { enqueueOwnQuestionDismissalWake } from "../services/native-runtime/own-question-wait.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { HELD_RECOVERY_BOUND_MS } from "../services/held-recovery-stop-at.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { attentionService } from "../services/attention.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { harnessCheckoutStatuses } from "../services/native-runtime/native-tool-call-limit.js";
import { capWakeRoutes } from "./helpers/cap-wake-routes.fork.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL, type PrpEvent, type PrpStructuredRunResult, type PrpTerminalState } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { createHeartbeatRunState, shouldResetTaskSessionForWake } from "../services/heartbeat/run-state.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";

const CAP = "pi_tool_call_limit_reached";
type Blocker = NonNullable<PrpStructuredRunResult["blocker"]>;

describe("the Pi driver's per-run tool-call cap continues the task on the same session (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), agentName = "Shipping worker";
  const userId = randomUUID(), reviewer = "Release reviewer", otherAgent = "Workspace maintainer";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-tool-call-limit-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: reviewer, email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Tool-call cap", issuePrefix: "TCC", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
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
    failed?: boolean; }, workerId = agentId) {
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

  it("stays a cap continuation through a workspace wait: a person's block then stops it, and its checkout never takes a blocked task", async () => {
    const { retries, issueId } = await capRun({ blocker: capBlocker });
    const scheduled = retries[0]!;
    // The workspace wait replaces the reason and keeps the wake's context (heartbeat/retries.ts scheduleBoundedRetryForRun).
    const waitId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: waitId, companyId, agentId, status: "scheduled_retry", retryOfRunId: scheduled.id,
      scheduledRetryReason: "workspace_busy", scheduledRetryAttempt: 1, scheduledRetryAt: new Date(),
      contextSnapshot: { ...(scheduled.contextSnapshot as Record<string, unknown>), retryReason: "workspace_busy", wakeReason: "workspace_busy" } });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    expect(await createPostgresRunDispatchAdapter(db).evaluateScheduledRetryGate({ companyId, runId: waitId,
      retryReasonOverride: "workspace_busy", now: new Date() })).toMatchObject({ allowed: false, errorCode: "issue_blocked" });
    expect(harnessCheckoutStatuses(scheduled.contextSnapshot as Record<string, unknown>)).not.toContain("blocked");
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

  it("stops a workspace retry if the board blocks the task after promotion", async () => {
    const { retries, issueId, runId } = await capRun({ blocker: selfBlocker });
    // Release the finished editor before its successor can be promoted.
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.id, issueId), eq(issues.executionRunId, runId)));
    const cap = retries[0]!;
    const now = cap.scheduledRetryAt!;
    const adapter = createPostgresRunDispatchAdapter(db);
    const promoted = await adapter.promoteOrCancelDueRetry({ companyId, runId: cap.id, now });
    expect(promoted).toMatchObject({ outcome: "promoted" });
    await db.update(issues).set({ executionRunId: cap.id }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: now, finishedAt: now, errorCode: "workspace_busy",
      resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "Waiting for the shared execution workspace", recordedAt: now.toISOString() } } }).where(eq(heartbeatRuns.id, cap.id));
    const scheduled = await heartbeatService(db).scheduleBoundedRetry(cap.id, { now, retryReason: "workspace_busy",
      wakeReason: "workspace_busy_retry", delayMs: 60_000, maxAttempts: 1 });
    expect(scheduled).toMatchObject({ outcome: "scheduled" });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, cap.id));
    expect(retry?.contextSnapshot?.livenessContinuationReason).toBe(CAP);
    const due = { companyId, runId: retry!.id, now: retry!.scheduledRetryAt! };
    expect(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "promoted" });
    const check = () => adapter.cancelStaleQueuedRun({ ...due, expectedStatus: "queued" });
    expect(await check()).toMatchObject({ outcome: "not_stale" });
    const unblockDescriptor = { owner: "board" as const, action: "Wait for approval." };
    await db.update(issues).set({ status: "blocked", unblockDescriptor, executionRunId: null }).where(eq(issues.id, issueId));
    expect(await check()).toMatchObject({ outcome: "cancelled", errorCode: "issue_blocked" });
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor });
  });

  it.each(["chat", "late chat", "child", "late child"])("a capped plain reply yields to the queued %s", async kind => {
    const id = randomUUID();
    const chat = kind.endsWith("chat");
    const late = kind.startsWith("late");
    const trigger = `late_input_${id.replaceAll("-", "")}`;
    try {
      const { decision, retries, issue } = await capRun({ plainReply: true, claimPolicy: true, beforeFinalize: async (issueId, runId) => {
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
        .toMatchObject({ status: kind === "late child" ? "queued" : "deferred_issue_execution", runId: null });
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
  async function release(runId: string) {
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
    }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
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

  it("keeps the due successor while its predecessor still owns execution, promoting it once after release", async () => {
    const { runId, issue, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after" });
    expect(issue.executionRunId).toBe(runId);
    const cap = retries[0]!;
    const adapter = createPostgresRunDispatchAdapter(db);
    const due = { companyId, runId: cap.id, now: cap.scheduledRetryAt! };
    expect.soft(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "not_promoted" });
    const [waiting] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
    expect.soft(waiting).toMatchObject({ id: cap.id, status: "scheduled_retry", scheduledRetryAttempt: 1 });
    expect.soft(waiting!.scheduledRetryAt!.getTime()).toBeGreaterThan(due.now.getTime());
    expect.soft(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, cap.id)))
      .toMatchObject([{ status: "queued", id: cap.wakeupRequestId }]);
    await release(runId);
    const next = { ...due, now: waiting!.scheduledRetryAt! };
    expect(await adapter.promoteOrCancelDueRetry(next)).toMatchObject({ outcome: "promoted" });
    expect(await adapter.promoteOrCancelDueRetry(next)).toMatchObject({ outcome: "not_promoted" });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId)))
      .toMatchObject([{ id: cap.id, status: "queued", wakeupRequestId: cap.wakeupRequestId }]);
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

  it.each(["clean", "settling", "live", "orphaned", "orphaned then comment", "orphaned sweep first", "non-cap",
    "clean relay", "orphaned relay", "orphaned relay then comment"])(
    "board comment during cap recovery: %s predecessor", async state => {
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Release worker ${state}`, status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" } });
    const { runId, issueId, retries, issue } = await capRun({ blocker: externalBlocker, refusedFinishes: "after",
      notice: state === "non-cap" ? "none" : "bound", disconnectAfterCommit: state.startsWith("orphaned"),
      beforeFinish: async (task, source) => {
        await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task));
      } }, agentId);
    const heartbeat = heartbeatService(db);
    // The host relays the person's persisted identity, without forcing a
    // manual wake or disabling coalescing. Exercise that admission as well.
    const relay = state.includes("relay") ? pluginHost() : null;
    const send = async (body: string) => {
      if (relay) {
        const comment = await relay.issues.createComment({ companyId, issueId, actorUserId: userId, body });
        expect(comment).toMatchObject({ authorType: "user", authorUserId: userId, body });
        return comment.id;
      }
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId, body });
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId, commentId }, contextSnapshot: { issueId, wakeCommentId: commentId } });
      return commentId;
    };
    const useLocalProcess = () => db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued after handoff')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    const expectDelivery = async (requested: string[], requestId: string | null) => {
      await heartbeat.drainActiveRunExecutions();
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      // Count actual wake inputs, not later runs re-reading the thread as history.
      expect.soft(runs.filter(row => row.startedAt && Array.isArray(row.contextSnapshot?.wakeCommentIds) && row.contextSnapshot.wakeCommentIds.length))
        .toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("continued after handoff"),
          contextSnapshot: { wakeReason: requestId ? "task_retry" : "issue_commented", wakeCommentIds: requested,
            ...(requestId ? { taskRetryRequestId: requestId } : {}) } }]);
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: requested })).toEqual(new Set(requested));
    };
    if (state === "non-cap") {
      expect(issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
      expect(retries).toHaveLength(0);
      await release(runId);
      await useLocalProcess();
      await expectDelivery([await send("The environment is ready. Continue now.")], null);
      return;
    }
    const successor = retries[0]!;
    expect(issue).toMatchObject({ executionRunId: runId, checkoutRunId: runId });
    const task = () => db.select().from(issues).where(eq(issues.id, issueId)).then(rows => rows[0]!);
    const sweptFirst = state === "orphaned sweep first";
    if (sweptFirst) {
      await heartbeat.sweepStaleIssueLocks({ companyId, issueId });
      expect(await task()).toMatchObject({ executionRunId: null, checkoutRunId: null });
    }
    const commentId = await send("Please include the release checklist.");
    const split = { executionRunId: successor.id, checkoutRunId: sweptFirst ? null : runId };
    expect(await task()).toMatchObject(split);
    if (state === "live") await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, runId));
    // The old controller never drains. Sweep the split as a new controller, then run normal promotion.
    await heartbeat.sweepStaleIssueLocks({ companyId, issueId });
    const adapter = createPostgresRunDispatchAdapter(db);
    const due = { companyId, runId: successor.id, now: successor.scheduledRetryAt! };
    const promote = () => adapter.promoteOrCancelDueRetry(due);
    const outcome = state === "settling" ? await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId }, promote)
      : { acquired: true as const, value: await promote() };
    if (!outcome.acquired) throw new Error(outcome.reason);
    const result = outcome.value;
    const clean = state.startsWith("clean");
    if (clean) {
      expect.soft(result).toMatchObject({ outcome: "promoted" });
      expect.soft(await task()).toMatchObject({ executionRunId: successor.id, checkoutRunId: null });
      expect(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "not_promoted" });
    } else {
      expect(result).toMatchObject({ outcome: "not_promoted" });
      expect(await task()).toMatchObject(split);
    }
    const followup = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.requestedByActorId, userId), sql`${agentWakeupRequests.payload}->>'commentId' = ${commentId}`));
    // A cap successor can be cancelled without starting. Neither manual nor
    // relayed input can rely on that run to deliver its receipt.
    expect(followup).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId)))
      .toMatchObject([{ id: successor.id, status: clean ? "queued" : "scheduled_retry", wakeupRequestId: successor.wakeupRequestId }]);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, successor.wakeupRequestId!)))
      .toMatchObject([{ status: "queued", runId: successor.id }]);
    const later = (elapsed: number) => adapter.promoteOrCancelDueRetry({ ...due, now: new Date(due.now.getTime() + elapsed) });
    if (state === "live") {
      expect(await later(HELD_RECOVERY_BOUND_MS + 1)).toMatchObject({ outcome: "not_promoted" });
      expect(await task()).toMatchObject({ ...split, status: "in_progress" });
      return;
    }
    if (state.startsWith("orphaned")) {
      const predecessor = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
      const owner = (await predecessor()).runnerProfileJson?.nativeWorkspaceFinalizationOwner;
      expect(owner).toMatchObject({ token: expect.any(String) });
      expect((await predecessor()).status).toBe("succeeded");
      expect(await later(HELD_RECOVERY_BOUND_MS / 2)).toMatchObject({ outcome: "not_promoted" });
      expect.soft(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, successor.id)))
        .toMatchObject([{ resultJson: { executionWait: { firstPendingAt: due.now.getTime() } } }]);
      expect(await task()).toMatchObject({ ...split, status: "in_progress" });
      expect.soft(await later(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
      const blocked = await task();
      expect.soft(blocked).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
      const presentation = await taskInterruptionPresentation(db, blocked);
      expect.soft(presentation).toMatchObject({ canRetry: true, userAction: "unblock" });
      expect.soft((await attentionService(db).list(companyId, { userId, view: "all" })).items
        .filter(item => item.subject.id === issueId && item.dedupKey.startsWith("blocked-owner:"))).toHaveLength(1);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId)))
        .toMatchObject([{ status: "cancelled", startedAt: null }]);
      expect(await later(HELD_RECOVERY_BOUND_MS * 2)).toMatchObject({ outcome: "not_promoted" });
      await useLocalProcess();
      await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: followup[0]!.id });
      await heartbeat.drainActiveRunExecutions();
      expect.soft(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, followup[0]!.id)))
        .toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      expect((await predecessor()).runnerProfileJson?.nativeWorkspaceFinalizationOwner).toEqual(owner);
      const requested = [commentId];
      let requestId: string | null = null;
      if (state.endsWith("then comment")) {
        requested.push(await send("The environment is ready. Continue now."));
      } else {
        const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
          idempotencyKey: randomUUID(), observedRunId: presentation!.observedRunId });
        expect(receipt).toMatchObject({ accepted: true, stale: false });
        requestId = receipt.requestId!;
        await heartbeat.resumeTaskRetry(companyId, requestId);
      }
      await expectDelivery(requested, requestId);
      return;
    }
    if (state === "settling") {
      // Ownership retired normally before this next check. Cleanup wins even at the deadline.
      expect(await later(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "promoted" });
      expect(await task()).toMatchObject({ status: "in_progress", executionRunId: successor.id, checkoutRunId: null });
      return;
    }
    const [worker] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    try {
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      // A retry reads the thread. Its successful delivery retires the saved
      // comment; that comment must not also launch a second turn of its own.
      expect(runs.find(row => row.id === successor.id)).toMatchObject({ status: "succeeded", stdoutExcerpt: expect.stringContaining("continued"),
        contextSnapshot: { executionContinuation: { messages: expect.arrayContaining([expect.objectContaining({ id: commentId })]) } } });
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [commentId] })).toEqual(new Set([commentId]));
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, followup[0]!.id)))
        .toMatchObject([{ status: "cancelled", error: "Queued messages were already delivered to a completed run", runId: null }]);
      expect(runs.filter(row => row.contextSnapshot?.wakeCommentId === commentId)).toEqual([]);
    } finally {
      await db.update(agents).set({ adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig }).where(eq(agents.id, agentId));
    }
  });

  describe.each(["board", "plugin-user", "plugin-peer", "chat", "email", "agent"])("cap input %s", route => {
    const peer = route === "plugin-peer" || route === "agent";
    const channel = route === "chat" || route === "email";
    it.each(["retry", "later", "normal", "release", ...(peer ? ["failed retry"] : []), ...(channel ? ["reverse retry", "reverse later"] : [])])("delivery: %s", async order => {
      const agentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: `Worker ${route} ${order}`, status: "active",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" } });
      const routes = capWakeRoutes(db, companyId, agentId, userId);
      const { heartbeat } = routes;
      const timeout = order.endsWith("retry") || order.endsWith("later");
      const failFirst = order === "failed retry" ? await mkdtemp(join(tmpdir(), "cap-failed-retry-")) : null;
      let first: string | undefined;
      try {
        const { issueId, runId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", disconnectAfterCommit: timeout,
          beforeFinish: async (task, source) => { await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task)); },
          aroundFinalize: route === "board" ? async (task, commit) => { first = await routes.boardRace(task, commit); } : undefined }, agentId);
        const successor = retries[0]!;
        if (order.startsWith("reverse")) first = await routes.relay(issueId, "Please include the checklist.");
        const inbound = channel ? await routes.channel(issueId, route === "email") : null;
        if (route === "board") expect(first).toBeDefined();
        const id = first ?? (peer ? await routes.agentComment(issueId, route === "plugin-peer")
          : await routes.relay(issueId, "Please include the checklist."));
        const wanted = inbound ? [inbound.commentId, id] : [id];
        const receiptFor = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${id}`));
        await expect.poll(async () => (await receiptFor()).length).toBeGreaterThan(0);
        const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, id));
        const [receipt] = (await receiptFor()).filter(row => row.requestedByActorId === (peer ? comment!.authorAgentId : userId));
        expect.soft(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null,
          requestedByActorType: peer ? "agent" : "user", requestedByActorId: peer ? comment!.authorAgentId : userId });
        const readWake = (key: string) => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, key)).then(rows => rows[0]);
        const checkChannel = async () => {
          if (inbound) expect.soft(await readWake(inbound.receipt.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
            requestedByActorId: inbound.receipt.requestedByActorId, idempotencyKey: inbound.receipt.idempotencyKey,
            payload: { _paperclipWakeContext: { wakeCommentIds: [inbound.commentId] } } });
        };
        await checkChannel();
        const adapter = createPostgresRunDispatchAdapter(db);
        const due = (ms: number) => adapter.promoteOrCancelDueRetry({ companyId, runId: successor.id,
          now: new Date(successor.scheduledRetryAt!.getTime() + ms) });
        const command = failFirst ? `const fs = require('node:fs');
          const marker = ${JSON.stringify(failFirst)} + '/attempt';
          if (!fs.existsSync(marker)) { fs.writeFileSync(marker, 'failed'); process.exit(1); }
          console.log('received');` : "console.log('received')";
        await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
          args: ["-e", command], cwd: process.cwd() } }).where(eq(agents.id, agentId));
        if (timeout) {
          expect(await due(0)).toMatchObject({ outcome: "not_promoted" });
          expect(await due(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
          expect.soft(await readWake(receipt!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
            requestedByActorType: receipt!.requestedByActorType, requestedByActorId: receipt!.requestedByActorId,
            agentId, companyId, source: receipt!.source, idempotencyKey: receipt!.idempotencyKey, payload: receipt!.payload });
          await checkChannel();
          if (order.endsWith("retry")) {
            const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
              idempotencyKey: randomUUID(), observedRunId: successor.id });
            expect(retry.accepted).toBe(true);
            await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
          } else wanted.push(await routes.relay(issueId, "Please continue now."));
        } else {
          if (order === "release") {
            expect(await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId }, () => due(0)))
              .toMatchObject({ acquired: true, value: { outcome: "not_promoted" } });
          } else await release(runId);
          expect(await due(5000)).toMatchObject({ outcome: "promoted" });
          await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        }
        await heartbeat.drainActiveRunExecutions();
        if (inbound) {
          await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: inbound.receipt.id });
          await heartbeat.drainActiveRunExecutions();
        }
        const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
        if (peer && order.endsWith("retry")) {
          const retry = runs.find(row => row.contextSnapshot?.wakeReason === "task_retry");
          expect.soft(retry).toMatchObject({ status: failFirst ? "failed" : "succeeded" });
          const ownRuns = runs.filter(row => row.wakeupRequestId === receipt!.id);
          expect.soft(ownRuns).toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("received"),
            contextSnapshot: { wakeCommentIds: [id] } }]);
          expect.soft(ownRuns[0]?.startedAt?.getTime()).toBeGreaterThanOrEqual(retry!.finishedAt!.getTime());
          expect.soft(await readWake(receipt!.id)).toMatchObject({ requestedByActorType: "agent",
            requestedByActorId: comment!.authorAgentId, runId: ownRuns[0]?.id });
        }
        const consumers = runs.filter(row => row.status === "succeeded").flatMap(row => {
          const ids = row.contextSnapshot?.wakeCommentIds;
          const history = (row.contextSnapshot?.executionContinuation as { messages?: { id: string }[] })?.messages ?? [];
          return [...new Set([...(Array.isArray(ids) ? ids : []), ...(row.retryOfRunId ? history.map(m => m.id) : [])])];
        });
        expect.soft(consumers.sort()).toEqual([...wanted].sort());
        expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: wanted })).toEqual(new Set(wanted));
      } finally {
        await routes.close();
        if (failFirst) await rm(failFirst, { recursive: true, force: true });
      }
    }, 60_000);
  });

  async function pendingCap(label: string, orphaned = false, projectLater = false) {
    const worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: `Worker ${label}`, status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const { issueId, runId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", claimPolicy: true,
      disconnectAfterCommit: orphaned, projectLater, beforeFinish: async (task, source) => {
        await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task));
      } }, worker);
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

  describe.each(["plugin-user", "plugin-peer"])("before promotion: %s", route => {
    it.each(["POST", "PATCH", "blocked"])("relay then %s", async method => {
      const { worker, issueId, runId, cap, routes, due, wakes, runs, processWorker } = await pendingCap(`${route} ${method}`);
      await release(runId);
      const first = route === "plugin-user" ? await routes.relay(issueId, "Send the checklist.") : await routes.agentComment(issueId, true);
      const receipt = (await wakes()).find(w => w.payload?.commentId === first)!;
      if (method === "blocked") {
        await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
        expect(await due()).toMatchObject({ outcome: "gate_suppressed" });
        expect((await runs()).find(r => r.id === cap.id)).toMatchObject({ status: "cancelled", errorCode: "issue_blocked" });
        expect((await wakes()).find(w => w.id === receipt.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
        return;
      }
      await processWorker();
      const second = await routes.boardInput(issueId, method);
      await expect.poll(async () => (await wakes()).some(w => w.payload?.commentId === second)).toBe(true);
      await routes.heartbeat.drainActiveRunExecutions();
      const attempts = await runs();
      expect.soft(attempts.find(row => row.id === cap.id)).toMatchObject({ status: "cancelled", startedAt: null });
      expect.soft((await wakes()).find(w => w.id === receipt.id)?.runId).not.toBe(cap.id);
      const ids = attempts.filter(row => row.status === "succeeded").flatMap(row => row.contextSnapshot?.wakeCommentIds ?? []);
      expect.soft(ids.sort()).toEqual([first, second].sort());
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [first, second] })).toEqual(new Set([first, second]));
    });
  });

  it("early Retry advances the cap attempt; timeout does not requeue a second Retry", async () => {
    const { issueId, cap, routes, due, wakes, runs } = await pendingCap("early Retry", true);
    const request = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: cap.id });
    expect(request).toMatchObject({ accepted: true, scheduledRetryRunId: cap.id });
    await routes.heartbeat.retryScheduledRetryNow({ issueId, actor: { actorType: "user", actorId: userId } });
    await routes.heartbeat.resumeTaskRetry(companyId, request.requestId!);
    expect(await due(HELD_RECOVERY_BOUND_MS + 5000)).toMatchObject({ outcome: "gate_suppressed" });
    expect((await wakes()).filter(w => w.reason === "task_retry")).toMatchObject([{ id: request.requestId, status: "coalesced", runId: cap.id }]);
    expect((await runs()).filter(r => r.retryOfRunId)).toMatchObject([{ id: cap.id, status: "cancelled" }]);
  });

  // Finish the actual admitted wake through the native port and release drain,
  // without a provider. No delivery of a deferred comment is simulated here.
  async function finishAdmitted(issueId: string, worker: string, runId: string, duringTurn?: () => Promise<void>) {
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256 }).where(eq(heartbeatRuns.id, runId));
    await issueService(db).checkout(issueId, worker, ["todo", "blocked", "in_progress"], runId);
    const identity = { companyId, issueId, agentId: worker, runId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "cap-done" });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    if (duringTurn) {
      let sourceSeq = 0;
      for (const eventType of ["turn.submitted", "turn.started", "turn.accepted"] as const) {
        sourceSeq++;
        await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
          sourceEventId: `${runnerInstanceId}:${sourceSeq}`, sourceSeq, runId, normalizedSessionId: sessionId, turnId: `turn-${runId}`,
          eventType, priority: 0, emittedAt: new Date().toISOString(), payload: {} });
      }
      await duringTurn();
    }
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      turnId: `turn-${runId}`, callerResultId: `${runId}:result` });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId))).toMatchObject([{ toStatus: "done" }]);
    await release(runId);
  }

  // Enter the real scheduler at the persisted, pre-provider deferral boundary
  // used by the workspace, AI connection and agent-directory deferral paths.
  // There is no live sandbox or credential provider in this PostgreSQL rig.
  type Wait = "workspace_busy" | "ai_connection_busy" | "agent_directory_busy";
  async function waitBeforeProvider(issueId: string, attempt: typeof heartbeatRuns.$inferSelect, reason: Wait, race = false) {
    const now = new Date();
    const workspace = reason === "workspace_busy", directory = reason === "agent_directory_busy";
    const assigneeFlag = directory ? "preparationWaitDeferredWhileAssignee"
      : workspace ? "workspaceBusyDeferredWhileAssignee" : "aiConnectionBusyDeferredWhileAssignee";
    // Claim the original cap turn. Delivery and subsequent resource waits
    // must already have been given execution by release or the scheduler.
    if (attempt.scheduledRetryReason === CAP) await db.update(issues).set({ executionRunId: attempt.id })
      .where(and(eq(issues.id, issueId), sql`${issues.executionRunId} is null`));
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ executionRunId: attempt.id }]);
    const [cancelled] = await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: now, finishedAt: now, errorCode: reason,
      contextSnapshot: { ...attempt.contextSnapshot, [assigneeFlag]: true },
      resultJson: { executionRecovery: { kind: directory ? "agent_directory_wait" : workspace ? "workspace_wait" : "ai_connection_wait",
        providerWorkStarted: false },
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "Waiting for the shared resource", recordedAt: now.toISOString() } } })
      .where(and(eq(heartbeatRuns.id, attempt.id), eq(heartbeatRuns.status, "queued"))).returning();
    expect(cancelled).toBeDefined();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now })
      .where(eq(agentWakeupRequests.id, attempt.wakeupRequestId!));
    const schedule = () => heartbeatService(db).scheduleBoundedRetry(attempt.id, { now, retryReason: reason,
      wakeReason: `${reason}_retry`, delayMs: 60_000, maxAttempts: directory ? 30 : (attempt.scheduledRetryAttempt ?? 0) + 1,
      preserveWakeContext: directory });
    const results = await Promise.all(race ? [schedule(), schedule()] : [schedule()]);
    expect(results).toContainEqual(expect.objectContaining({ outcome: "scheduled" }));
    const replacements = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, attempt.id));
    expect(replacements).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: reason }]);
    return replacements[0]!;
  }

  async function promoteWait(attempt: typeof heartbeatRuns.$inferSelect) {
    const adapter = createPostgresRunDispatchAdapter(db);
    const due = { companyId, runId: attempt.id, now: attempt.scheduledRetryAt! };
    expect(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "promoted" });
    expect(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "not_promoted" });
  }

  describe.each(["peer", "email"])("resource wait: %s", kind => {
    it.each(["cap workspace", "cap AI", "cap directory", "delivery workspace", "delivery AI", "delivery directory", "both"])(
      "delivers once after %s", async order => {
      const { worker, issueId, runId, cap, routes, runs, wakes, due, processWorker } = await pendingCap(`wait ${kind} ${order}`);
      await release(runId);
      const send = async () => kind === "peer" ? routes.agentComment(issueId, true) : (await routes.channel(issueId, true)).commentId;
      let commentId: string;
      const busy: Wait = order.endsWith("directory") ? "agent_directory_busy" : order.endsWith("AI") ? "ai_connection_busy" : "workspace_busy";
      expect(await due()).toMatchObject({ outcome: "promoted" });
      let next = cap;
      if (order.startsWith("cap") || order === "both") {
        next = await waitBeforeProvider(issueId, next, busy);
        await promoteWait(next);
      }
      await finishAdmitted(issueId, worker, next.id, async () => { commentId = await send(); });
      const original = (await wakes()).find(w => w.payload?.commentId === commentId!)!;
      expect(original).toMatchObject({ status: "queued", requestedByActorType: kind === "peer" ? "agent" : "system" });
      let delivery = (await runs()).find(row => row.wakeupRequestId === original.id)!;
      for (const reason of order === "both" ? ["workspace_busy", "ai_connection_busy"] as const : order.startsWith("delivery") ? [busy] : []) {
        const count = (await wakes()).length;
        delivery = await waitBeforeProvider(issueId, delivery, reason, true);
        expect(await wakes()).toHaveLength(count);
        expect((await wakes()).find(row => row.id === original.id)).toMatchObject({ runId: delivery.id, status: "queued",
          claimedAt: null, finishedAt: null, payload: original.payload, requestedByActorId: original.requestedByActorId });
        await promoteWait(delivery);
      }
      await processWorker();
      await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
      await routes.heartbeat.drainActiveRunExecutions();
      const consumers = (await runs()).filter(row => row.status === "succeeded" && row.contextSnapshot?.wakeCommentId === commentId!);
      expect.soft(consumers).toMatchObject([{ id: delivery.id, stdoutExcerpt: expect.stringContaining("received"),
        contextSnapshot: { wakeCommentIds: [commentId!] } }]);
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [commentId!] })).toEqual(new Set([commentId!]));
      expect((await wakes()).find(row => row.id === original.id)).toMatchObject({ status: "completed", runId: delivery.id,
        requestedByActorType: original.requestedByActorType, requestedByActorId: original.requestedByActorId,
        idempotencyKey: original.idempotencyKey, payload: { commentId: commentId! } });
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done" }]);
    });
  });

  it.each(["reassigned", "cancelled", "ownership changed", "comment deleted", "already read", "provider started", "unbound cap"])(
    "refuses a post-Done resource claim when %s", async change => {
      const { worker, issueId, runId, cap, routes, wakes, runs, due } = await pendingCap(`refuse ${change}`);
      await release(runId);
      expect(await due()).toMatchObject({ outcome: "promoted" });
      let id: string;
      await finishAdmitted(issueId, worker, cap.id, async () => { id = await routes.agentComment(issueId, true); });
      const receipt = (await wakes()).find(w => w.payload?.commentId === id!)!;
      const delivery = (await runs()).find(r => r.wakeupRequestId === receipt.id)!;
      const wait = await waitBeforeProvider(issueId, delivery, "workspace_busy");
      if (change === "reassigned") await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
      if (change === "cancelled") await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, issueId));
      if (change === "ownership changed") await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      if (change === "comment deleted") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, id!));
      if (change === "already read") await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "succeeded",
        startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId, wakeCommentId: id!, wakeCommentIds: [id!] } });
      if (change === "provider started") await db.update(heartbeatRuns).set({
        resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: true } },
      }).where(eq(heartbeatRuns.id, delivery.id));
      if (change === "unbound cap") {
        const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "succeeded",
          scheduledRetryReason: CAP, contextSnapshot: { issueId } }).returning();
        await db.update(agentWakeupRequests).set({ payload: { ...receipt.payload, deferredBehindCapRunId: other!.id } })
          .where(eq(agentWakeupRequests.id, receipt.id));
      }
      expect(await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: wait.id, now: wait.scheduledRetryAt! }))
        .toMatchObject({ outcome: "gate_suppressed" });
      expect((await runs()).find(row => row.id === wait.id)).toMatchObject({ status: "cancelled", startedAt: null });
    });

  it.each(["peer", "email"])("ordinary Done still retires unrequested %s follow-ups outside the cap", async kind => {
    const worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: `Ordinary ${kind}`, status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" } });
    const routes = capWakeRoutes(db, companyId, worker, userId);
    const { runId, issueId, issue } = await capRun({ notice: "none", claimPolicy: true, beforeFinish: async task => {
      if (kind === "peer") await routes.agentComment(task, true);
      else await routes.channel(task, true);
    } }, worker);
    expect(issue.status).toBe("done");
    await release(runId);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, worker)))
      .toMatchObject([{ status: "cancelled", runId: null, error: "Deferred execution wake no longer applies to a terminal task" }]);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done" }]);
  });

  it.each(["peer", "email"])("delivers fresh %s input arriving after the cap turn opened, even after Done", async kind => {
    const { worker, issueId, runId, cap, routes, runs, due, processWorker } = await pendingCap(`live ${kind}`);
    await release(runId);
    const send = async () => kind === "peer" ? routes.agentComment(issueId, true) : (await routes.channel(issueId, true)).commentId;
    let id: string;
    expect(await due()).toMatchObject({ outcome: "promoted" });
    await finishAdmitted(issueId, worker, cap.id, async () => { id = await send(); });
    await processWorker();
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    expect.soft((await runs()).filter(row => row.status === "succeeded" && row.contextSnapshot?.wakeCommentId === id!))
      .toMatchObject([{ stdoutExcerpt: expect.stringContaining("received"), contextSnapshot: { wakeCommentIds: [id!] } }]);
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id!] })).toEqual(new Set([id!]));
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done" }]);
  });

  it("keeps the peer receipt separate when cap scheduling precedes terminal projection", async () => {
    const { worker, issueId, runId, cap, routes, wakes, runs, due, processWorker } = await pendingCap("before projection", true, true);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ executionRunId: runId }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toMatchObject([{ status: "running" }]);
    const id = await routes.agentComment(issueId, true);
    const receipt = (await wakes()).find(row => row.payload?.commentId === id)!;
    expect.soft(receipt).toMatchObject({ status: "deferred_issue_execution", payload: { deferredBehindCapRunId: cap.id } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await due();
    expect(await due(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
    await processWorker();
    const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: cap.id });
    await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
    await routes.heartbeat.drainActiveRunExecutions();
    expect.soft((await runs()).filter(row => row.wakeupRequestId === receipt.id))
      .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentIds: [id] } }]);
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id] })).toEqual(new Set([id]));
  });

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

  it.each(["peer", "email", "chat"])("keeps a later relay separate from %s input during the running Retry", async kind => {
    const { worker, issueId, cap, routes, due, wakes, runs, processWorker } = await pendingCap(`during Retry ${kind}`, true);
    const channel = kind === "peer" ? null : await routes.channel(issueId, kind === "email");
    await routes.close();
    const first = channel?.commentId ?? await routes.agentComment(issueId, true);
    const saved = channel?.receipt ?? (await wakes()).find(row => row.payload?.commentId === first)!;
    await due();
    expect(await due(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
    const [slot] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "running",
      startedAt: new Date(), contextSnapshot: {} }).returning();
    const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: cap.id });
    await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
    const next = (await runs()).find(row => row.status === "queued")!;
    let second: string;
    await finishAdmitted(issueId, worker, next.id, async () => {
      second = await routes.relay(issueId, "Continue with the next request.");
      expect.soft((await wakes()).find(row => row.id === saved.id)?.payload).toEqual(saved.payload);
    });
    await processWorker();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot!.id));
    await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
    await routes.heartbeat.drainActiveRunExecutions();
    const delivered = (await runs()).filter(r => r.status === "succeeded").flatMap(r => r.contextSnapshot?.wakeCommentIds ?? []);
    expect.soft(delivered.sort()).toEqual([first, second!].sort());
    expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [first, second!] }))
      .toEqual(new Set([first, second!]));
  });

  describe.each(["chat", "email"])("mixed native Done: %s", kind => {
    it.each(["user first", "channel first"])("%s, timeout then Retry", async order => {
      const { worker, issueId, cap, routes, due, wakes, runs, processWorker } = await pendingCap(`${kind} ${order}`, true);
      try {
        const send = () => routes.relay(issueId, "Please include the checklist.");
        const first = order === "user first" ? await send() : null;
        const channel = await routes.channel(issueId, kind === "email");
        const person = first ?? await send();
        const saved = (await wakes()).filter(row => row.status === "deferred_issue_execution");
        expect.soft(saved).toHaveLength(2);
        expect.soft(saved.find(row => row.payload?.commentId === person)).toMatchObject({ runId: null,
          requestedByActorType: "user", requestedByActorId: userId });
        expect.soft(saved.find(row => row.id === channel.receipt.id)).toMatchObject({ runId: null,
          payload: { _paperclipWakeContext: { wakeCommentIds: [channel.commentId] } } });
        await due();
        expect(await due(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
        const [slot] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "running",
          startedAt: new Date(), contextSnapshot: {} }).returning();
        const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
          idempotencyKey: randomUUID(), observedRunId: cap.id });
        await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
        const next = (await runs()).find(r => r.status === "queued")!;
        expect(next).toMatchObject({ contextSnapshot: { wakeReason: "task_retry", wakeCommentIds: [person] } });
        await finishAdmitted(issueId, worker, next.id);
        await processWorker();
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot!.id));
        await routes.heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: channel.receipt.id });
        await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
        await routes.heartbeat.drainActiveRunExecutions();
        const expected = [person, channel.commentId];
        if (kind === "email") expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done" }]);
        const delivered = (await runs()).filter(r => r.status === "succeeded").flatMap(r => r.contextSnapshot?.wakeCommentIds ?? []);
        expect.soft(delivered.sort()).toEqual(expected.sort());
        expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker,
          commentIds: [person, channel.commentId] })).toEqual(new Set(expected));
      } finally { await routes.close(); }
    });
  });

  describe.each(["peer", "email"])("terminal policy: %s", origin => {
    it.each(["Retry", "comment"])("timeout then %s then native Done", async action => {
      const { worker, issueId, cap, routes, due, wakes, runs, processWorker } = await pendingCap(`${origin} ${action}`, true);
      const id = origin === "peer" ? await routes.agentComment(issueId, true) : (await routes.channel(issueId, true)).commentId;
      const receipt = (await wakes()).find(w => w.payload?.commentId === id)!;
      expect.soft(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await due();
      expect(await due(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
      // Occupy the sole slot so the admitted run can use the native conformance port.
      const [slot] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker, status: "running", startedAt: new Date(), contextSnapshot: {} }).returning();
      if (action === "Retry") {
        const retry = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
          idempotencyKey: randomUUID(), observedRunId: cap.id });
        await routes.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
      } else await routes.relay(issueId, "Continue now.");
      const next = (await runs()).find(r => r.status === "queued")!;
      expect(next).toMatchObject({ contextSnapshot: { wakeReason: action === "Retry" ? "task_retry" : "issue_commented" } });
      await finishAdmitted(issueId, worker, next.id);
      await processWorker();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot!.id));
      await routes.heartbeat.resumeQueuedRunsForAgent(companyId, worker);
      await routes.heartbeat.drainActiveRunExecutions();
      expect.soft((await runs()).filter(row => row.wakeupRequestId === receipt.id))
        .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentIds: [id] } }]);
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: worker, commentIds: [id] })).toEqual(new Set([id]));
      expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "done" }]);
    });
  });

  it("keeps two comments behind one cap run on their own receipts", async () => {
    const { issueId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", disconnectAfterCommit: true,
      beforeFinish: async (task, source) => {
        await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task));
      } });
    const routes = capWakeRoutes(db, companyId, agentId, userId);
    const peer = await routes.agentComment(issueId, true);
    const person = await routes.relay(issueId, "Please include the checklist.");
    const successor = retries[0]!;
    const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      eq(agentWakeupRequests.status, "deferred_issue_execution"))).orderBy(agentWakeupRequests.requestedAt);
    expect(waiting).toMatchObject([{ requestedByActorType: "agent", runId: null, payload: { commentId: peer } },
      { requestedByActorType: "user", runId: null, payload: { commentId: person } }]);
    const adapter = createPostgresRunDispatchAdapter(db);
    const due = { companyId, runId: successor.id, now: successor.scheduledRetryAt! };
    expect(await adapter.promoteOrCancelDueRetry(due)).toMatchObject({ outcome: "not_promoted" });
    expect(await adapter.promoteOrCancelDueRetry({ ...due, now: new Date(due.now.getTime() + HELD_RECOVERY_BOUND_MS) }))
      .toMatchObject({ outcome: "gate_suppressed" });
    for (const wake of waiting) {
      const [returned] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
      expect(returned).toMatchObject({ requestedByActorId: wake.requestedByActorId, requestedByActorType: wake.requestedByActorType,
        agentId, companyId, payload: wake.payload, status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null });
      expect(returned!.payload).toEqual(wake.payload);
    }
  });

  it("bounds the cap wait if the lock sweep beats any board follow-up", async () => {
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Recovery worker", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" } });
    const { runId, issueId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after", disconnectAfterCommit: true,
      beforeFinish: async (task, source) => {
        await db.update(issues).set({ checkoutRunId: source }).where(eq(issues.id, task));
      } }, agentId);
    const successor = retries[0]!;
    const heartbeat = heartbeatService(db);
    await heartbeat.sweepStaleIssueLocks({ companyId, issueId });
    const read = () => db.select().from(issues).where(eq(issues.id, issueId)).then(rows => rows[0]!);
    expect(await read()).toMatchObject({ checkoutRunId: null, executionRunId: null, status: "in_progress" });
    const adapter = createPostgresRunDispatchAdapter(db);
    const at = (delay: number) => adapter.promoteOrCancelDueRetry({ companyId, runId: successor.id,
      now: new Date(successor.scheduledRetryAt!.getTime() + delay) });
    expect.soft(await at(0)).toMatchObject({ outcome: "not_promoted" });
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('unexpected launch')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    expect.soft(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, successor.id)))
      .toMatchObject([{ startedAt: null, status: "scheduled_retry" }]);
    expect.soft(await at(HELD_RECOVERY_BOUND_MS)).toMatchObject({ outcome: "gate_suppressed" });
    const task = await read();
    expect.soft(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: externalBlocker.unblockAction } });
    expect(await taskInterruptionPresentation(db, task)).toMatchObject({ canRetry: true, userAction: "unblock" });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]?.runnerProfileJson?.nativeWorkspaceFinalizationOwner)
      .toMatchObject({ token: expect.any(String) });
  });

  it.each(["blocked", "reassigned", "other checkout", "Stop"])("honors %s while the cap predecessor is settling", async change => {
    const { issueId, retries } = await capRun({ blocker: externalBlocker, refusedFinishes: "after" });
    const cap = retries[0]!;
    if (change === "blocked") await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    if (change === "reassigned") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: userId }).where(eq(issues.id, issueId));
    if (change === "other checkout") {
      const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" }).returning();
      await db.update(issues).set({ checkoutRunId: other!.id }).where(eq(issues.id, issueId));
    }
    if (change === "Stop") await db.update(heartbeatRuns).set({ resultJson: { startupCancellation: { requestedByUserId: userId } } })
      .where(eq(heartbeatRuns.id, cap.id));
    const outcome = await createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: cap.id, now: cap.scheduledRetryAt! });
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
});
