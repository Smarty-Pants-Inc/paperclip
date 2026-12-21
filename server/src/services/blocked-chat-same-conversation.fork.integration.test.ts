// test-budget:allow-standalone-db: fork-only real-Postgres cases for a blocked agent chat continuing in the same conversation; the owning upstream suites may not be extended by fork cases (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb,
  environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations,
  nativeRunResults,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { cancellationResultJson } from "./run-cancellation.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { heartbeatService } from "./heartbeat.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a blocked agent chat continues in its same conversation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("blocked-chat-same-conversation-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
  });
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const person = "board-person";
  type ChatFixture = {
    companyId: string; agentId: string; issueId: string; holdId: string;
    firstRunId: string; secondRunId: string; sessionId: string;
  };

  /** A chat whose first turn stopped with a save hold exhausted while its files were still being recovered.
   *  A second turn starts during that save, is refused by the retained sandbox binding, and the save completes. */
  async function blockedChat(input: { pendingQuestion?: boolean } = {}): Promise<ChatFixture> {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const firstRunId = randomUUID(), secondRunId = randomUUID(), sessionId = randomUUID();
    const finishedAt = new Date(Date.now() - 20 * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Fork chat", defaultResponsibleUserId: person,
      issuePrefix: `BC${companyId.replaceAll("-", "").slice(0, 6)}` });
    await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`,
      createdAt: finishedAt, updatedAt: finishedAt }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active",
      membershipRole: "owner" }).onConflictDoNothing();
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "A chat with the agent", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: person, statusVersion: 4, lastStatusDecisionId: randomUUID(),
      conversationAgentId: agentId, conversationUserId: person, conversationState: "active" });
    await db.insert(heartbeatRuns).values({ id: firstRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: sessionId, runtimeMode: "native", status: "failed", errorCode: "adapter_failed", error: "adapter_failed",
      startedAt: new Date(finishedAt.getTime() - 5 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 6 * 60_000),
      responsibleUserId: person, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_commented" } });
    await db.insert(nativeRunFinalizations).values({ runId: firstRunId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    // Exhausted and adopted by system recovery: its save is still the reason the task is held.
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${firstRunId}`,
      nextAction: "Recovering saved work…", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId: firstRunId, originalFailureCode: "adapter_failed", nativeFailureBlock: { runId: firstRunId, statusVersion: 4 },
        workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
        systemRecovery: { ...createSystemRecovery(firstRunId), state: "exhausted", phase: "preserve_files",
          attempts: 5, retriesUsed: 5, failure: { code: "source_unavailable", retryClass: "use_alternative_strategy",
            evidenceFingerprint: "fixture" } } } }).returning();
    // The second turn starts while the save is still held and is refused by the retained sandbox binding.
    const duringSave = new Date(finishedAt.getTime() + 60_000);
    await db.insert(heartbeatRuns).values({ id: secondRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: sessionId, runtimeMode: "native", status: "failed", errorCode: "adapter_failed",
      error: "native_controller_recovery_missing_evidence:retained_sandbox_binding",
      startedAt: duringSave, finishedAt: new Date(duringSave.getTime() + 1_000),
      createdAt: new Date(duringSave.getTime() - 1_000), responsibleUserId: person, nativePhase: "terminal_failure",
      contextSnapshot: { issueId, previousRunId: firstRunId, wakeReason: "issue_commented" } });
    await db.insert(nativeRunFinalizations).values({ runId: secondRunId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => person,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    await release({ companyId, runId: secondRunId, now: new Date(), suppressImmediateRecovery: true });
    if (input.pendingQuestion) {
      await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "question", status: "pending",
        continuationPolicy: "wake_assignee", sourceRunId: secondRunId, payload: {} } as typeof issueThreadInteractions.$inferInsert);
    }
    // The save finishes: its state is complete and the files are recovered.
    const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
    await db.update(issueRecoveryActions).set({ evidence: { ...current!.evidence,
      systemRecovery: { ...(current!.evidence.systemRecovery as object), state: "complete", phase: "settle_result_or_dispatch" },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: firstRunId, status: "recovered",
        stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    return { companyId, agentId, issueId, firstRunId, secondRunId, sessionId, holdId: hold!.id };
  }

  it("continues the chat by itself after the save completes, with the block receipt on the earlier hold", async () => {
    const f = await blockedChat();
    // The release recorded the refusal on the earlier save hold and opened none of its own.
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(holds).toHaveLength(1);
    expect(holds[0]!.evidence.nativeFailureBlock).toMatchObject({ runId: f.secondRunId });
    expect(await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.secondRunId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
  }, 60_000);

  it("keeps a pending question person-owned even after the save completes", async () => {
    const f = await blockedChat({ pendingQuestion: true });
    expect(await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.secondRunId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).not.toBeNull();
  }, 60_000);

  // A committed native stop, as the unrequested-cancel fixture seeds it: baseline 3, real release, real admission.
  async function seedStoppedConversation(input: { chat?: boolean; sessionId?: string; extraResult?: Record<string, unknown> } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID();
    const startedAt = new Date(Date.now() - 15 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Fork conversation", defaultResponsibleUserId: person,
      issuePrefix: `CV${companyId.replaceAll("-", "").slice(0, 6)}` });
    await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`,
      createdAt: startedAt, updatedAt: startedAt }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active",
      membershipRole: "owner" }).onConflictDoNothing();
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: person,
      ...(input.chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active" } : {}) });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: input.sessionId ?? null, runtimeMode: "native", status: "cancelled", startedAt, finishedAt,
      errorCode: "cancelled", error: "Native session cancelled", invocationSource: "assignment", triggerDetail: "system",
      completionContractId: contractId, nativePhase: "committed", runnerInstanceId: randomUUID(),
      responsibleUserId: person, contextSnapshot: { issueId, source: "chat:github", wakeReason: "issue_commented" },
      resultJson: { ...cancellationResultJson({ status: "cancelled", startedAt, finishedAt, runtimeMode: "native",
        errorCode: "cancelled", error: "Native session cancelled", resultJson: {} }, "cancelled",
        { stopReason: "cancelled", prpRunTerminalState: "cancelled" }, "cancelled", "Native session cancelled"),
        ...input.extraResult } });
    if (input.sessionId) {
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: { sessionId: input.sessionId }, sessionDisplayId: input.sessionId, lastRunId: sourceRunId });
    }
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", canonicalSha256: resultId,
      resultJson: { summary: "The Pi run stopped before it completed.", terminal: { runTerminalState: "cancelled",
        turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" } } });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "committed", resultId, attempt: 1 });
    await db.update(issues).set({ executionRunId: sourceRunId }).where(eq(issues.id, issueId));
    const lease = { id: randomUUID(), companyId, heartbeatRunId: sourceRunId, provider: "boat", providerLeaseId: `box-${sourceRunId}` };
    await db.insert(environmentLeases).values({ ...lease, leasePolicy: "ephemeral", status: "released", releasedAt: finishedAt,
      cleanupStatus: "success", metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease,
        { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => person,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    await release({ companyId, runId: sourceRunId, now: new Date(), suppressImmediateRecovery: true });
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, agentId, issueId, sourceRunId };
  }
  type Fixture = Awaited<ReturnType<typeof seedStoppedConversation>>;

  async function personMessage(f: Fixture) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: person, body: "Continue our chat." });
    await heartbeatService(db).wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: f.issueId, commentId },
      contextSnapshot: { source: "issue.comment", issueId: f.issueId, wakeCommentId: commentId } });
    await heartbeatService(db).resumeExecutionWaitComments({ companyId: f.companyId });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.sourceRunId));
    await heartbeatService(db).resumeRemoteStopComments(source);
  }
  const successors = (f: Fixture) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.status, "queued"), ne(heartbeatRuns.id, f.sourceRunId)));

  it("a person's next message on a blocked chat continues the kept conversation (same session) when the account is unchanged", async () => {
    const sessionId = randomUUID();
    const f = await seedStoppedConversation({ chat: true, sessionId });
    await personMessage(f);
    const queued = await successors(f);
    expect(queued, JSON.stringify(await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.error,
      context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId)))).toHaveLength(1);
    expect(queued[0]!.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId });
    expect(queued[0]!.contextSnapshot?.forceFreshSession).not.toBe(true);
    const [saved] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, f.companyId),
      eq(agentTaskSessions.agentId, f.agentId), eq(agentTaskSessions.taskKey, f.issueId)));
    expect(saved).toMatchObject({ sessionDisplayId: sessionId, lastRunId: f.sourceRunId });
  }, 60_000);

  it("a task (not a chat) still starts fresh on the person's next message, as today", async () => {
    const f = await seedStoppedConversation({ chat: false, sessionId: randomUUID() });
    await personMessage(f);
    const queued = await successors(f);
    expect(queued).toHaveLength(1);
    expect(queued[0]!.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId, forceFreshSession: true });
  }, 60_000);

  it("a chat whose kept checkpoint was refused starts fresh and says why", async () => {
    const sessionId = randomUUID();
    const f = await seedStoppedConversation({ chat: true, sessionId,
      extraResult: { nativeExactResumeRefusal: { reason: "fixture: checkpoint is stale" } } });
    await personMessage(f);
    const queued = await successors(f);
    expect(queued).toHaveLength(1);
    expect(queued[0]!.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId, forceFreshSession: true });
    expect(String(queued[0]!.contextSnapshot?.freshSessionReason)).toContain("checkpoint");
  }, 60_000);
});
