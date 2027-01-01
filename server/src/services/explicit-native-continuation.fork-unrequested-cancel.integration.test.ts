// test-budget:allow-standalone-db: fork-only real-Postgres case beside the upstream continuation suite (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases,
  heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { cancellationResultJson } from "./run-cancellation.js";
import { createDurableChatWakeupRequest } from "./durable-chat-wakeup.js";
import { admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { heartbeatService } from "./heartbeat.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { requestTaskRetry } from "./task-retry.js";

// A native run can end `cancelled` although nobody asked it to stop (the runner lost its Pi session:
// "Native session cancelled", cancellation source `unknown`, initiator system). The run still commits the accepted
// result that records that ending, so its finalization stays `committed` with a result. The release then opens the
// board hold `native_continuation_requires_reconciliation` and blocks the task. A person's Retry, a person's message
// and a linked person's GitHub review request must each start a new turn once the run's stop is proven; before the
// fix each waited `controller_settling` ("The cancelled run still needs verified cleanup") for good.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a native run cancelled without anyone's Stop after its result committed", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("unrequested-cancel-continuation-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const person = "board-person";
  type Stop = "nobody" | "person";
  type Environment = "remote_stopped" | "remote_pending" | "local_stopped";

  /** The run as a review run cut by its runner ended, then the real release that opened the board hold. */
  async function seedCommittedCancel(input: { stop?: Stop; environment?: Environment; marks?: Record<string, unknown>;
    context?: Record<string, unknown>; chatOwner?: string; errorCode?: string } = {}) {
    const stop = input.stop ?? "nobody", environment = input.environment ?? "remote_stopped";
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID();
    const startedAt = new Date(Date.now() - 15 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Fork review", defaultResponsibleUserId: person,
      issuePrefix: `U${companyId.replaceAll("-", "").slice(0, 8)}` });
    await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`,
      createdAt: startedAt, updatedAt: startedAt }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    // A task started from a GitHub review request: not an Agent Chat conversation.
    await db.insert(issues).values({ id: issueId, companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: person });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    const ended = { status: "cancelled", startedAt, finishedAt, runtimeMode: "native" as const, errorCode: "cancelled",
      error: "Native session cancelled", resultJson: stop === "person" ? {
        cancelledByActorType: "user", cancelledByUserId: person, executionCancellation: { state: "requested" },
      } : {} };
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", startedAt, finishedAt, errorCode: input.errorCode ?? "cancelled", error: ended.error,
      invocationSource: "assignment", triggerDetail: "system", completionContractId: contractId, nativePhase: "committed",
      processPid: environment === "local_stopped" ? 999_999_999 : null, runnerInstanceId: randomUUID(),
      contextSnapshot: { issueId, source: "chat:github", ...input.context },
      // The cancellation record the run's terminal write keeps when no Stop was recorded.
      resultJson: { ...cancellationResultJson(ended, "cancelled", { stopReason: "cancelled", prpRunTerminalState: "cancelled" },
        "cancelled", "Native session cancelled"),
        // A requested stop's mark can sit beside a cancellation that its terminal write still classified as unknown.
        ...input.marks } });
    if (input.chatOwner) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: input.chatOwner,
      conversationState: "active" }).where(eq(issues.id, issueId));
    // The synthetic result the runner sends for a cut turn, accepted and committed.
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", canonicalSha256: resultId,
      resultJson: { summary: "The Pi run stopped before it completed.", terminal: { runTerminalState: "cancelled",
        turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" } } });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "committed", resultId,
      attempt: 1 });
    await db.update(issues).set({ executionRunId: sourceRunId }).where(eq(issues.id, issueId));
    let lease: { id: string; companyId: string; heartbeatRunId: string; provider: string; providerLeaseId: string } | null = null;
    if (environment !== "local_stopped") {
      lease = { id: randomUUID(), companyId, heartbeatRunId: sourceRunId, provider: "boat", providerLeaseId: `box-${sourceRunId}` };
      await db.insert(environmentLeases).values({ ...lease, leasePolicy: "ephemeral",
        ...(environment === "remote_stopped" ? { status: "released", releasedAt: finishedAt, cleanupStatus: "success",
          metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } }
          : { status: "active" }) });
    }
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => person,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    await release({ companyId, runId: sourceRunId, now: new Date(), suppressImmediateRecovery: true });
    // Occupy the agent's only slot so a new turn is admitted (queued) without launching a provider.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, agentId, issueId, sourceRunId, resultId, lease };
  }
  type Fixture = Awaited<ReturnType<typeof seedCommittedCancel>>;

  const heartbeat = () => heartbeatService(db);
  async function newComment(f: Fixture, at = new Date()) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: person, body: "GitHub review request: review the updated commits.", createdAt: at, updatedAt: at });
    return commentId;
  }
  /** One person's input through its real admission path. */
  async function deliver(f: Fixture, kind: "message" | "retry" | "github") {
    if (kind === "retry") {
      const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: person,
        actorSource: "session", idempotencyKey: randomUUID(), observedRunId: f.sourceRunId });
      expect(receipt).toMatchObject({ accepted: true, stale: false });
      await heartbeat().resumeTaskRetry(f.companyId, receipt.requestId!);
      return;
    }
    const commentId = await newComment(f);
    if (kind === "message") {
      await heartbeat().wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: person, payload: { issueId: f.issueId, commentId },
        contextSnapshot: { source: "issue.comment", issueId: f.issueId, wakeCommentId: commentId } });
      return;
    }
    // A GitHub review request whose sender is linked to this person.
    const request = createDurableChatWakeupRequest({ id: randomUUID(), companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, commentId, requestedByActorType: "user", requestedByActorId: person, requestedAt: new Date(),
      authorize: async () => {} });
    await heartbeat().wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "External chat message received",
      requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: f.issueId, wakeCommentId: commentId, mutation: "chat_message_received" },
      contextSnapshot: { issueId: f.issueId, wakeCommentId: commentId, source: "chat:github" }, durableChatRequest: request });
  }
  const successors = (f: Fixture) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.status, "queued"), ne(heartbeatRuns.id, f.sourceRunId)));
  const waits = async (f: Fixture) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
    .map(wake => (wake.payload?.executionWait as { reason?: string } | undefined)?.reason ?? "none");
  const hold = async (f: Fixture) => (await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.cause, "native_continuation_requires_reconciliation"))))[0];
  /** What a server does on its own afterwards: the sweeps that resume saved waits. */
  async function sweep(f: Fixture) {
    await heartbeat().resumeExecutionWaitComments({ companyId: f.companyId });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.sourceRunId));
    await heartbeat().resumeRemoteStopComments(source);
  }
  async function expectHeldHistory(f: Fixture) {
    // The cut turn's committed result stays history: never rewritten, applied again or replayed.
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.sourceRunId));
    expect(coordinator).toMatchObject({ phase: "committed", resultId: f.resultId, leaseOwner: null });
    const [result] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.id, f.resultId));
    expect(result).toMatchObject({ schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: "cancelled" } } });
  }

  it("the release opens the board hold and blocks the task, and leaves the committed row as it is", async () => {
    const f = await seedCommittedCancel();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.sourceRunId));
    expect(source.resultJson?.cancellation).toMatchObject({ source: "unknown", expected: false, initiator: { type: "system" },
      reason: "Execution stopped without a recorded cancellation request: Native session cancelled" });
    expect(await hold(f)).toMatchObject({ status: "active", ownerType: "board", evidence: { runId: f.sourceRunId } });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "blocked" });
    await expectHeldHistory(f);
    // Nothing automatic continues a cancelled turn: the hold waits for a person.
    await sweep(f);
    expect(await hold(f)).toMatchObject({ status: "active" });
    expect(await successors(f)).toEqual([]);
  });

  it.each(["message", "retry", "github"] as const)(
    "a person's %s starts one fresh turn once the run's stop is proven", async kind => {
      const f = await seedCommittedCancel();
      await deliver(f, kind);
      await sweep(f);
      expect(await waits(f)).toEqual([]);
      const queued = await successors(f);
      expect(queued).toHaveLength(1);
      // A new turn in a fresh session, after the stopped one; the old turn is not resumed.
      expect(queued[0].contextSnapshot).toMatchObject({ issueId: f.issueId, previousRunId: f.sourceRunId, forceFreshSession: true });
      expect(await hold(f)).toMatchObject({ status: "resolved", evidence: { explicitUserContinuation: {
        previousRunId: f.sourceRunId, actorId: person, runId: queued[0].id } } });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0].status).not.toBe("blocked");
      await expectHeldHistory(f);
      // The same input delivered again starts nothing more.
      await sweep(f);
      expect(await successors(f)).toHaveLength(1);
    });

  it("a person's message waits for the remote environment's termination receipt, then starts", async () => {
    const f = await seedCommittedCancel({ environment: "remote_pending" });
    await deliver(f, "message");
    await sweep(f);
    expect(await waits(f)).toEqual(["remote_cleanup"]);
    expect(await successors(f)).toEqual([]);
    const lease = f.lease!;
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) },
    }).where(eq(environmentLeases.id, lease.id));
    await sweep(f);
    expect(await waits(f)).toEqual([]);
    expect(await successors(f)).toHaveLength(1);
  });

  it("keeps the stop proofs: an owned coordinator, a successor or a live local process still holds the input", async () => {
    for (const proof of ["lease_owner", "successor", "live_process"] as const) {
      const f = await seedCommittedCancel({ environment: "local_stopped" });
      if (proof === "lease_owner") await db.update(nativeRunFinalizations).set({ leaseOwner: "another-controller",
        leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, f.sourceRunId));
      if (proof === "successor") await db.update(nativeRunFinalizations).set({ failureDetail: { successorRunId: randomUUID() } })
        .where(eq(nativeRunFinalizations.runId, f.sourceRunId));
      if (proof === "live_process") await db.update(heartbeatRuns).set({ processPid: process.pid })
        .where(eq(heartbeatRuns.id, f.sourceRunId));
      await deliver(f, "message");
      await sweep(f);
      expect({ proof, waits: await waits(f) }).toEqual({ proof,
        waits: [proof === "live_process" ? "process_running" : "controller_settling"] });
      expect(await successors(f)).toEqual([]);
      expect(await hold(f)).toMatchObject({ status: "active" });
    }
  });

  it("a message written before the run ended does not restart it", async () => {
    const f = await seedCommittedCancel();
    const commentId = await newComment(f, new Date(Date.now() - 5 * 60_000));
    await heartbeat().wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: f.issueId, commentId },
      contextSnapshot: { source: "issue.comment", issueId: f.issueId, wakeCommentId: commentId } });
    expect(await waits(f)).toEqual(["message_predates_stop"]);
    expect(await successors(f)).toEqual([]);
  });

  it("a person's Stop stays a Stop: their Retry does not undo it", async () => {
    const f = await seedCommittedCancel({ stop: "person" });
    expect(await hold(f)).toMatchObject({ status: "active" });
    await deliver(f, "retry");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).toMatchObject({ status: "active" });
    await expectHeldHistory(f);
  });

  // Each mark a requested stop leaves. The run's cancellation is still `unknown` / not expected / system, as a Pause's
  // or a control-plane cancel's terminal write can leave it, so only the mark tells that someone asked.
  const at = new Date(Date.now() - 2 * 60_000).toISOString();
  const requestedStops: Array<[string, Record<string, unknown>]> = [
    ["a manual Pause's turn stop", { pauseTurnStop: { requestedAt: at } }],
    ["a Pause's turn stop after Resume", { pauseTurnStop: { requestedAt: at }, agentPauseResume: { claimedAt: at } }],
    ["a governance pause", { pauseStop: { holds: ["manual"] } }],
    ["a tree hold's turn stop", { treeHoldTurnStop: { holdId: randomUUID(), stoppedAt: at } }],
    ["a control-plane cancel request", { executionCancellation: { state: "requested", requestedAt: at } }],
    ["a held person's Stop", { personStopHeld: { requestedAt: at } }],
    ["a person's Stop mark", { personStop: { requestedAt: at } }],
    ["a reassignment stop", { reassignmentStopRequested: true }],
    ["a retirement retry stop", { retirementRetryStop: { requestedAt: at } }],
    ["a startup cancel", { startupCancellation: { requestedAt: at } }],
    ["a native cancel intent", { nativeCancellation: { schema: "paperclip.native-cancellation.v1", dispatchState: "requested" } }],
    ["an agent's cancel", { cancelledByActorType: "agent", cancelledByAgentId: randomUUID() }],
    ["a person's cancel id alone", { cancelledByUserId: person }],
    ["an operator interrupt", { operatorInterrupted: true, interruptedByActorType: "user" }],
    ["a queued message's interrupt", { queuedCommentInterruptQueueId: randomUUID() }],
    ["a budget hard stop at admission", { budgetAdmissionStop: { scopeType: "agent", scopeId: randomUUID(), reason: "Budget hard stop reached" } }],
    ["a task closed while its run waited for input", { cancelledByIssueStatus: "done" }],
    ["the closed task's id", { cancelledIssueId: randomUUID() }],
    ["a cancelled question", { cancelledInteractionId: randomUUID() }],
    ["a withdrawn question", { withdrawnInteractionId: randomUUID() }],
    ["a question's withdrawer type", { withdrawnByActorType: "user" }],
    ["a question's withdrawer", { withdrawnByActorId: person }],
    ["a status decision's cancel", { cancelledByActorId: "native-status-committer" }],
    ["an interrupter's id", { interruptedByActorId: person }],
    ["an interrupt's source", { interruptionSource: "issue_comment_interrupt" }],
    ["an interrupted task's id", { interruptedIssueId: randomUUID() }],
    ["a confirmed reassignment stop", { reassignmentStopConfirmed: true }],
    ["a confirmed stop for closing the task", { terminalizationStopConfirmed: true }],
    ["a task change's stop", { issueMutationStopId: randomUUID() }],
    ["a case hand-off's yield", { caseHandoffYieldStop: true }],
    ["a case hand-off's id", { caseHandoffId: randomUUID() }],
    ["a case hand-off's release", { caseHandoffExecutionReleased: { schema: "paperclip.case-handoff-release.v1" } }],
    ["a tree hold's suppression", { treeHoldSuppression: { holdId: randomUUID(), rootIssueId: null } }],
    ["a tree hold's resume", { treeHoldResume: { claimedAt: at } }],
    ["a person's Stop readmitted", { personStopReadmitted: { readmittedAt: at } }],
    ["a Pause's input readmitted", { pauseReturnedReadmitted: { readmittedAt: at } }],
    ["a held turn ended for a configuration change", { heldNativeConfigurationEnd: true }],
  ];
  it.each(requestedStops)("a requested stop stays held for a person's message: %s", async (_name, marks) => {
    const f = await seedCommittedCancel({ marks });
    await deliver(f, "message");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).not.toMatchObject({ status: "resolved" });
    await expectHeldHistory(f);
  });

  // The watchdog's own stop of a stalled turn leaves a stop's records too: a cancellation of the control plane, its fence and
  // the native cancellation. Nobody asked for it, so a person's message goes on. Another stop's mark beside them still counts.
  const stalledStop = { cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, reason: "Paperclip stopped this run.", recordedAt: at },
    startupCancellation: { errorCode: "run_stalled", requestedAt: at, beforeNativeSelection: false },
    executionCancellation: { state: "requested", requestedAt: at, request: { reason: "Paperclip stopped this run.", errorCode: "run_stalled" } },
    nativeCancellation: { schema: "paperclip.native-cancellation.v1", dispatchState: "acknowledged", dispatched: true, recordedAt: at },
    stallTurnStop: { turnId: "turn-1", requestedAt: at, cancelAttempts: [at], settlement: { at, settled: true } } };
  it("a person's message goes on after the watchdog's own stop of a stalled turn", async () => {
    const f = await seedCommittedCancel({ marks: stalledStop, errorCode: "run_stalled" });
    await deliver(f, "message");
    await sweep(f);
    expect(await waits(f)).toEqual([]);
    expect(await successors(f)).toHaveLength(1);
    await expectHeldHistory(f);
  });
  it.each<[string, Record<string, unknown>]>([
    ...requestedStops.filter(([, marks]) => !["startupCancellation", "nativeCancellation", "executionCancellation"].some(own => own in marks)),
    ["a cancellation that the watchdog did not order", { startupCancellation: { requestedAt: at } }],
    ["no record of the watchdog's stop", { stallTurnStop: undefined }],
    ["a cancellation of unknown source", { cancellation: { ...stalledStop.cancellation, source: "unknown", expected: false } }],
    ["a budget's Stop inside the watchdog's fence", { startupCancellation: { ...stalledStop.startupCancellation,
      budgetEnforcement: { companyId: randomUUID(), scopeType: "agent", scopeId: randomUUID() } } }],
    ["another caller's cancel request", { executionCancellation: { state: "requested", requestedAt: at, request: { reason: "Cancelled by control plane" } } }],
    ["a cancel request that names no caller", { executionCancellation: { state: "requested", requestedAt: at } }],
    ["a native cancel intent from before the watchdog's stop", { nativeCancellation: { ...stalledStop.nativeCancellation, recordedAt: new Date(Date.parse(at) - 1_000).toISOString() } }],
  ])("a requested stop beside the watchdog's stays held for a person's message: %s", async (_name, marks) => {
    const f = await seedCommittedCancel({ marks: { ...stalledStop, ...marks }, errorCode: "run_stalled" });
    await deliver(f, "message");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).not.toMatchObject({ status: "resolved" });
    await expectHeldHistory(f);
  });

  // The watchdog first interrupts the turn. That mark says that an interrupt was sent, not that it ended the run. Only the
  // cancellation that the finalizer writes for the interrupt says so, and it has the interrupt's own time.
  const interrupted = (state: string, recordedAt: string) => ({ cancellation: { ...stalledStop.cancellation, recordedAt },
    stallTurnStop: { turnId: "turn-1", requestedAt: at, interrupt: { state, at } } });
  it("a person's message goes on after a turn that the watchdog's interrupt ended as cancelled", async () => {
    const f = await seedCommittedCancel({ marks: interrupted("acknowledged", at) });
    await deliver(f, "message");
    await sweep(f);
    expect(await waits(f)).toEqual([]);
    expect(await successors(f)).toHaveLength(1);
  });
  it.each(["sent", "unconfirmed", "acknowledged"])("another cancellation of the control plane stays held although the watchdog's interrupt is %s", async state => {
    const f = await seedCommittedCancel({ marks: interrupted(state, new Date(Date.parse(at) + 1_000).toISOString()) });
    await deliver(f, "message");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).not.toMatchObject({ status: "resolved" });
    await expectHeldHistory(f);
  });

  // A question's cancel request lives in the run's context, not its result: closing the task, or withdrawing or
  // cancelling the question, records it while the run waits for input.
  it("a question's cancel request in the run's context stays held for a person's message", async () => {
    const f = await seedCommittedCancel({ context: { nativeQuestionCancellation: { version: 1, issueId: randomUUID(),
      kind: "interaction_withdrawn", interactionId: randomUUID(), requestedAt: at } } });
    await deliver(f, "message");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).not.toMatchObject({ status: "resolved" });
    await expectHeldHistory(f);
  });

  it("a Pause's turn stop stays held for a person's Retry after Resume", async () => {
    const f = await seedCommittedCancel({ marks: { pauseTurnStop: { requestedAt: at }, agentPauseResume: { claimedAt: at } } });
    expect(await hold(f)).toMatchObject({ status: "active" });
    await deliver(f, "retry");
    await sweep(f);
    expect(await successors(f)).toEqual([]);
    expect(await hold(f)).toMatchObject({ status: "active" });
  });

  it("on a chat task, only the chat's own person continues a cut run", async () => {
    const f = await seedCommittedCancel({ chatOwner: "chat-owner" });
    // Another person's message, written after the run ended, does not start a turn on someone's chat.
    const commentId = await newComment(f);
    const blocked: string[] = [];
    const admitted = await db.transaction(async tx => admitExplicitNativeContinuation({ db: tx as unknown as typeof db,
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, actorType: "user", actorId: person,
      reason: "issue_commented", commentId, successorRunId: randomUUID(), dryRun: true, onBlocked: reason => { blocked.push(reason); } }));
    expect({ admitted, blocked }).toEqual({ admitted: null, blocked: ["controller_settling"] });
  });
});
