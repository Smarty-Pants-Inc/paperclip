import { randomUUID } from "node:crypto";
import { and, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  approvals, assets, companies, issueApprovals, issueAttachments, issueRecoveryActions, issueRelations, issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoverCommittedNativeChatResponse } from "../services/native-runtime/native-run-finalizer.js";
import { readNativeResponsePresentationCandidates } from "../services/native-runtime/native-response-presentation-query.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { NATIVE_PROVIDER_USAGE_LIMIT, requestProviderLimitResumeRetry } from "../services/native-runtime/provider-limit-resume.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { issueService } from "../services/issues.js";
import { confirmNeverStartedStop } from "../services/person-stop-before-turn.js";
import { requestTaskRetry } from "../services/task-retry.js";

const support = await getRecoveryPostgresSupport({});

function gate() {
  let open!: () => void;
  const opened = new Promise<void>(resolve => { open = resolve; });
  return { open, opened };
}

/** How a scripted turn fails: with a provider error, because the model is at capacity (Paperclip tries again later), or
 * at the account's usage limit, which resets in five minutes. */
const turnErrors = {
  error: { code: "provider_error", message: "Provider stopped" },
  capacity: { codexErrorInfo: "serverOverloaded", message: "Selected model is at capacity." },
  get limit() {
    const message = "Usage limit reached";
    return { codexErrorInfo: "usageLimitExceeded", message, providerFailure: { schema: "paperclip.provider-failure.v1",
      provider: "openai", phase: "turn", category: "quota_exhausted", message, retryability: "requires_action",
      retryAt: new Date(Date.now() + 5 * 60_000).toISOString() } };
  },
  /** The same limit, and the turn ends without any report. */
  get limitWithoutReport(): typeof turnErrors.limit { return turnErrors.limit; },
};
type TurnError = keyof typeof turnErrors;

/** The scripted provider: one turn with this final message (none: only a progress message) and an accepted report. */
function completingBackend(db: ReturnType<typeof createDb>, final: () => string | null, failing: (runId: string) => TurnError | undefined, steer?: { send: () => Promise<void>; answer: "before steer" | "before input" | "after input" },
  channel: () => "final" | "unknown" = () => "final",
  // The model hands in its report with a tool call, before its turn ends (run.result.proposed). Without this the report comes with the end.
  handIn?: { report: (runId: string) => object | null; after: (runId: string) => Promise<void> }): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId = "";
    let turnId = "";
    const criteria = execution.completionContract.contract.criteria;
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
      contractRevision: execution.completionContract.contract.revision,
      criteria: criteria.map((criterion) => ({ criterionId: criterion.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })) } };
    let turn = Promise.withResolvers<string>();
    let steeredId: string | undefined;
    const capabilities = { resume: true, typedEvents: true, steering: !!steer, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      startTurn: async () => {
        turnId = randomUUID();
        turn.resolve(turnId);
        return { turnId };
      },
      steer: async input => { steeredId = input.correlationId; },
      async *events() {
        const turnId = await turn.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
          schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`, sourceSeq,
          runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
          schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload,
        });
        yield event(1, "turn.started", {});
        const failure = failing(identity.runId);
        if (failure) {
          turn = Promise.withResolvers<string>();
          yield event(2, "turn.failed", { status: "failed", error: turnErrors[failure] });
          return;
        }
        let seq = 2;
        const text = final();
        const answer = async function* () {
          yield event(seq++, "item.completed", { kind: "agentMessage", channel: text === null ? "progress" : channel(), text: text ?? "Checking." });
          const report = handIn?.report(identity.runId);
          if (!report) return;
          yield event(seq++, "run.result.proposed", { ...result, ...report });
          await handIn!.after(identity.runId);
        };
        if (steer?.answer === "before steer") yield* answer();
        if (steer) {
          await steer.send();
          if (steer.answer === "before input") yield* answer();
          if (!steeredId) throw new Error("The provider did not receive the steer");
          const itemId = `${turnId}:input:${steeredId}`;
          for (const type of ["item.started", "item.completed"] as const) {
            yield { ...event(seq++, type, { kind: "userMessage", item: { id: itemId } }), itemId };
          }
        }
        if (!steer || steer.answer === "after input") yield* answer();
        turn = Promise.withResolvers<string>();
        yield event(seq, "turn.completed", { status: "completed" });
      },
      result: async () => ({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId }),
      snapshot: async () => ({ backendKind: "mock", sessionId: "scripted-session", identity,
        providerSessionId: "scripted-provider-session", cursor: null, activeTurnId: steer ? turnId : null, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        if (!run?.runnerInstanceId) throw new Error("Normal native admission did not persist a runner identity");
        sourceInstanceId = run.runnerInstanceId;
        return { kind: "mock", name: "scripted", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
    return backend;
  };
}

// A person writes on a task. The agent answers and closes its turn with "yielded" (wait for the next reply). The answer
// is a comment on the task, whether the message started its run itself, waited first and was promoted later, or was
// saved when its run could not start and came with a Retry or a finished dependency.
// Real server services and a real database; only the model provider is scripted.
describe.skipIf(!support.supported)("the answer to a waiting or saved message shows on the task (fork)", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let companyId: string, agentId: string, userId: string;
  // What the scripted model does in the turn of each run.
  let onTurn: (runId: string) => Promise<void>;
  let beforeReport: (runId: string) => Promise<void>;
  let waitsFor: "response_wake" | "monitor";
  // How the scripted model ends its turn.
  let ends: "yielded" | "done" | "needs_review";
  let final: string | null;
  // "unknown": this provider doesn't say which of its messages is the final one.
  let channel: "final" | "unknown";
  let summary: string;
  let evidence: Array<{ ref: string }>;
  // The next turns fail in this way, in this order. Then a turn answers.
  let failures: TurnError[];
  const failed = new Map<string, TurnError>();
  let steer: Parameters<typeof completingBackend>[3];
  // The model hands in its report with a tool call, and this happens right after it.
  let handsIn: null | ((runId: string) => Promise<void>);
  // The provider no longer has the session of a run that was cut off.
  let sessionGone: boolean;

  const backend: () => NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = () => (execution, context) => {
    const report = (runId: string) => ({ reportedWorkDisposition: "yielded" as const, summary, evidence, verification: [],
      attentionRequests: [], continuation: { kind: waitsFor, summary: "Wait for a reply.", idempotencyKey: `reply-${runId}` } });
    const scripted = completingBackend(db, () => final, runId => failed.get(runId), steer, () => channel,
      { report: runId => handsIn && !failed.has(runId) ? report(runId) : null, after: async runId => handsIn?.(runId) })(execution, context);
    // A warm session serves the next run too, so the run is the one attached now.
    const script = (session: Awaited<ReturnType<typeof scripted.openSession>>) => ({
      ...session,
      startTurn: async (...args: Parameters<typeof session.startTurn>) => {
        const { runId } = session.identity();
        await onTurn(runId);
        const failure = failed.has(runId) ? undefined : failures.shift();
        if (failure) failed.set(runId, failure);
        return session.startTurn(...args);
      },
      result: async () => {
        const { runId } = session.identity();
        await beforeReport(runId);
        if (failed.get(runId) === "limitWithoutReport") return null;
        const turn = (await session.result())!;
        if (failed.has(runId)) return { ...turn,
          terminal: { ...turn.terminal, runTerminalState: "failed" as const, turnTerminalState: "failed" as const,
            reportedWorkDisposition: "needs_review" as const },
          result: { ...turn.result, reportedWorkDisposition: "needs_review" as const, summary: "Provider stopped",
            evidence: [], verification: [], attentionRequests: [] } };
        if (ends !== "yielded") return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: ends },
          result: { ...turn.result, reportedWorkDisposition: ends, summary, attentionRequests: ends === "done" ? []
            : [{ kind: "review", ownerClass: "human" as const, summary: "Please look at the report." }] } };
        return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: "yielded" as const },
          result: { ...turn.result, ...report(runId) } };
      },
    });
    return {
      ...scripted,
      openSession: async input => script(await scripted.openSession(input)),
      recoverSession: async (snapshot, options) => {
        if (sessionGone) return { recovered: false, reason: "The session is gone." };
        const recovery = await scripted.recoverSession!(snapshot, options);
        return recovery.recovered ? { ...recovery, session: script(recovery.session!) } : recovery;
      },
    };
  };

  beforeEach(async () => {
    ({ companyId, agentId } = fixture.current);
    db = createDb(fixture.current.temporary.connectionString, { maxConnections: 8 });
    onTurn = async () => {};
    beforeReport = async () => {};
    waitsFor = "response_wake";
    ends = "yielded";
    final = summary = "Done.";
    channel = "final";
    evidence = [];
    steer = undefined;
    failures = [];
    failed.clear();
    sessionGone = false;
    handsIn = null;
    userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", permissions: {}, adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend() });
  });

  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
    await db.$client.end();
  });

  async function task() {
    const [issue] = await db.insert(issues).values({ companyId, title: "Report", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    return issue!.id;
  }

  async function write(issueId: string, body = "Is the report ready?") {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body }).returning();
    return comment!.id;
  }

  // The wake the board's comment route sends (routes/issues.ts).
  const wake = (issueId: string, commentId: string) => heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system",
    reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
    payload: { issueId, commentId, mutation: "comment" },
    contextSnapshot: { issueId, taskKey: issueId, commentId, wakeCommentId: commentId, source: "issue.comment",
      wakeReason: "issue_commented" } });

  const wakeOf = async (runId: string) =>
    (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId)))[0]!;

  /** Whether the runs have ended and no start is left that a status decision asked for, such as the attempt after a failed
   * turn. The server's worker makes those starts (registerDeferredReceiptWork), up to 30 seconds later. Here they come at once. */
  const settled = async () => {
    const [asked] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      inArray(agentWakeupRequests.status, ["queued", "claimed"]), isNull(agentWakeupRequests.runId))).limit(1);
    const ended = heartbeat.getTaskDrainStatus().quiescent &&
      (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .every(run => run.status !== "queued" && run.status !== "running");
    if (ended && asked) await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    return ended && !asked;
  };
  const quiet = () => waitForCondition("the runs to settle", settled, 30_000);

  /** What a person and the board see of one run. */
  async function outcome(runId: string) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const replies = await db.select({ body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.createdByRunId, runId)))
      .orderBy(issueComments.createdAt, issueComments.id);
    return { status: run!.status, phase: finalization?.phase, decision: decision?.reasonCode, replies: replies.map(row => row.body) };
  }
  const shown = { status: "succeeded", phase: "committed", decision: "board_response_waiting", replies: ["Done."] };

  /** A run on the task is at work, the person writes, and the message waits until that run ends. */
  async function promotedBehindARun(issueId: string, saveMessage: (commentId: string) => Promise<unknown> = id => wake(issueId, id)) {
    const started = gate(), release = gate();
    let holderId: string | null = null;
    let promotedId = "";
    onTurn = async runId => {
      if (!holderId || runId === holderId) {
        holderId = runId;
        started.open();
        await release.opened;
      } else {
        promotedId = runId;
      }
    };
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } });
    await started.opened;
    const commentId = await write(issueId);
    await saveMessage(commentId);
    release.open();
    await quiet();
    expect(await wakeOf(promotedId)).toMatchObject({ reason: "issue_execution_promoted", requestedByActorType: "user" });
    return promotedId;
  }

  it("shows the answer to a message that starts its own run (control)", async () => {
    const issueId = await task();
    const run = await wake(issueId, await write(issueId));
    await quiet();
    expect(await outcome(run!.id)).toEqual(shown);
  }, 60_000);

  it("shows the answer to a message that waited behind a run and was promoted", async () => {
    expect(await outcome(await promotedBehindARun(await task()))).toEqual(shown);
  }, 60_000);

  // A card for the person is that turn's visible answer: no comment beside it, as before.
  it("stays quiet when the promoted run waits on a card it made for the person", async () => {
    const issueId = await task();
    let asked = false;
    beforeReport = async run => {
      if (asked || (await wakeOf(run)).reason !== "issue_execution_promoted") return;
      asked = true;
      await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "pending",
        sourceRunId: run, createdByAgentId: agentId, continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
          options: [{ id: "pdf", label: "PDF" }] }] } });
    };
    const runId = await promotedBehindARun(issueId);
    expect(await outcome(runId)).toMatchObject({ status: "succeeded", phase: "committed", replies: [] });
  }, 60_000);

  // A monitor wait keeps its own decision, and its closing message shows once, as before.
  it("leaves a promoted run that waits on a monitor as it was", async () => {
    const issueId = await task();
    beforeReport = async runId => {
      if ((await wakeOf(runId)).reason !== "issue_execution_promoted") return;
      waitsFor = "monitor";
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({ tool: "set_task_monitor",
        callId: randomUUID(), arguments: { idempotencyKey: "next-check", monitor: {
          nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Check later." } } });
    };
    expect(await outcome(await promotedBehindARun(issueId)))
      .toEqual({ status: "succeeded", phase: "committed", decision: "scheduled_monitor_waiting", replies: ["Done."] });
  }, 60_000);

  // A message that a Stop gave back is saved with the source "issue" (person-stop-before-turn.ts).
  it("answers a message saved after a Stop once", async () => {
    const issueId = await task();
    const runId = await promotedBehindARun(issueId, commentId => db.insert(agentWakeupRequests).values({ companyId, agentId,
      source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `person-stop-postpress:${randomUUID()}:${commentId}`,
      payload: { issueId, commentId, _paperclipWakeContext: { issueId, wakeReason: "issue_commented", commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId], forceFreshSession: false } } }));
    expect(await outcome(runId)).toEqual(shown);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await quiet();
    const replies = await db.select({ runId: issueComments.createdByRunId }).from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent")));
    expect(replies).toEqual([{ runId }]);
  }, 60_000);

  const configure = (model?: string) => db.update(agents).set({ status: "idle",
    adapterConfig: { provider: "pi_rpc", ...(model ? { model } : {}) } }).where(eq(agents.id, agentId));

  /** The person writes while the agent has no model: the run cannot start and the message is saved. Then the model is set. */
  async function savedMessage(issueId: string, files: string[] = []) {
    await configure();
    const commentId = await write(issueId);
    for (const originalFilename of files) {
      const [asset] = await db.insert(assets).values({ companyId, originalFilename, provider: "local_disk",
        objectKey: randomUUID(), contentType: "text/plain", byteSize: 1, sha256: "a".repeat(64) }).returning();
      await db.insert(issueAttachments).values({ companyId, issueId, issueCommentId: commentId, assetId: asset!.id });
    }
    const failed = await wake(issueId, commentId);
    await quiet();
    expect(await outcome(failed!.id)).toMatchObject({ status: "failed" });
    await configure("openai-codex/gpt-5.6");
    return { commentId, failedRunId: failed!.id };
  }

  /** The person presses Retry, as POST /issues/:id/retry does. */
  async function pressRetry(issueId: string, failedRunId: string, actorId = userId) {
    const receipt = await requestTaskRetry({ db, companyId, issueId, idempotencyKey: randomUUID(), observedRunId: failedRunId,
      actorId, actorSource: "session" });
    await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
    const [request] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    return request!.runId!;
  }

  async function retry(issueId: string, failedRunId: string, actorId = userId) {
    const runId = await pressRetry(issueId, failedRunId, actorId);
    await quiet();
    return runId;
  }

  async function blockedTask() {
    const issueId = await task();
    const blockerId = await task();
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    return { issueId, blockerId };
  }

  /** The blocker is done, and the wake the board's issue route sends for it. */
  async function resolveDependency(issueId: string, blockerId: string, carried: string[] = []) {
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blockerId));
    const run = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_blockers_resolved", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId, resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId], mutation: "blocker_done" },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", source: "issue.blockers_resolved",
        resolvedBlockerIssueId: blockerId, blockerIssueIds: [blockerId],
        ...(carried.length ? { wakeCommentIds: carried } : {}) } });
    return run!.id;
  }

  async function finishDependency(issueId: string, blockerId: string, carried: string[] = []) {
    const runId = await resolveDependency(issueId, blockerId, carried);
    await quiet();
    return runId;
  }

  const contextOf = async (runId: string) =>
    (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.contextSnapshot ?? {};
  const carriedBy = async (runId: string) => (await contextOf(runId)).wakeCommentIds ?? [];
  /** The messages that the run's own wake input puts into its opening. */
  const openingOf = async (runId: string) =>
    ((await contextOf(runId)).paperclipWake as { comments: Array<{ id: string }> }).comments.map(comment => comment.id);

  const agentReplies = async (issueId: string) => (await db.select({ body: issueComments.body }).from(issueComments)
    .where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent")))).map(row => row.body);

  async function requestFormat(issueId: string, runId: string) {
    await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "pending",
      sourceRunId: runId, createdByAgentId: agentId, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
        options: [{ id: "pdf", label: "PDF" }] }] } });
  }

  const answered = { status: "succeeded", phase: "committed", decision: "response_wake_waiting_for_input", replies: ["Done."] };
  const quietly = { ...answered, replies: [] };

  /** The latest attempt on the task, also one that could not start. */
  const latestRun = async (issueId: string) => (await db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(1))[0]!;

  it.each(["unanswered", "progress", "answered", "history only", "edited", "newer", "posted on Retry"] as const)(
    "shows the Retry answer after a provider failure only for a message that the failed turn got (%s)", async scenario => {
      const issueId = await task();
      await configure("openai-codex/gpt-5.6");
      const commentId = await write(issueId);
      failures = ["error", "error"];
      beforeReport = async runId => {
        if (!(await openingOf(runId)).includes(commentId)) return;
        if (scenario === "answered") await issueService(db).addComment(issueId, "Already sent.", { agentId, runId });
        if (scenario === "progress") await reportProgress(issueId, runId, "Checking.");
      };
      const failed = scenario === "history only"
        ? await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } })
        : await wake(issueId, commentId);
      await quiet();
      expect(failures).toEqual([]);
      const starts = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.runId, failed!.id), eq(heartbeatRunEvents.eventType, "turn.started")));
      expect(starts.length).toBeGreaterThan(0);
      expect(await openingOf(failed!.id)).toEqual(scenario === "history only" ? [] : [commentId]);
      expect((await outcome(failed!.id)).status).toBe("failed");
      if (scenario === "answered") expect(await agentReplies(issueId)).toContain("Already sent.");
      if (scenario === "progress") expect(await agentReplies(issueId)).toContain("Checking.");
      // Press Retry on the latest failed attempt after automatic recovery has settled.
      const last = await latestRun(issueId);
      expect(last.status).toBe("failed");
      if (scenario === "unanswered") expect(last.id).not.toBe(failed!.id);
      if (scenario === "edited") await db.update(issueComments).set({ body: "Different request", updatedAt: new Date() })
        .where(eq(issueComments.id, commentId));
      beforeReport = async runId => {
        if (scenario === "newer") await write(issueId, "And the appendix?");
        if (scenario === "posted on Retry") await issueService(db).addComment(issueId, "Report:\nDone.", { agentId, runId });
      };
      if (scenario === "posted on Retry") summary = "Which format?";
      const runId = await retry(issueId, last.id);
      expect(runId).toBeTruthy();
      // Restore presentation only. The message must not start another delivery.
      expect(await carriedBy(runId)).toEqual([]);
      expect(await openingOf(runId)).toEqual([]);
      const replies = scenario === "posted on Retry" ? ["Report:\nDone.", "Which format?"]
        // The failed turn's own post can be a part of the answer. In doubt the Retry repeats.
        : ["unanswered", "progress", "answered"].includes(scenario) ? ["Done."] : [];
      expect(await outcome(runId)).toEqual({ ...answered, replies });
      if (scenario === "unanswered") {
        // Even another delivery of the same original message must find the Retry’s visible answer.
        const again = await wake(issueId, commentId);
        await quiet();
        expect((await outcome(again!.id)).replies).toEqual([]);
        expect((await agentReplies(issueId)).filter(body => body === "Done.")).toHaveLength(1);
      }
    }, 60_000);

  it("shows the answer to a saved message that a Retry brings", async () => {
    const issueId = await task();
    const { commentId, failedRunId } = await savedMessage(issueId);
    const runId = await retry(issueId, failedRunId);
    expect(await carriedBy(runId)).toEqual([commentId]);
    expect(await outcome(runId)).toEqual(answered);
  }, 60_000);

  it("shows the answer to a saved message that a finished dependency brings, once", async () => {
    const { issueId, blockerId } = await blockedTask();
    const { commentId } = await savedMessage(issueId);
    const runId = await finishDependency(issueId, blockerId);
    expect(await carriedBy(runId)).toEqual([commentId]);
    expect(await outcome(runId)).toEqual(answered);
    // A later wake requesting the same message adds no second answer.
    const again = await finishDependency(issueId, blockerId, [commentId]);
    expect(again).not.toBe(runId);
    expect(await carriedBy(again)).toEqual([commentId]);
    expect(await outcome(again)).toEqual(quietly);
    expect(await agentReplies(issueId)).toEqual(["Done."]);
  }, 60_000);

  it.each([
    { posted: "Done.", closing: "Done.", extra: [] },
    { posted: "Report:\nDone.\nSee the table.", closing: "Done.", extra: [] },
    { posted: "Done.", closing: "Which format?", extra: ["Which format?"] },
    { posted: "Report:\nDone.", closing: "Done.\n\nWhich format?", extra: ["Done.\n\nWhich format?"] },
    { posted: "Not yet Done.", closing: "Done.", extra: ["Done."] },
  ])("adds only what is missing after the run posts '$posted' and closes with '$closing'", async ({ posted, closing, extra }) => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    summary = closing;
    beforeReport = async runId => {
      await issueService(db).addComment(issueId, posted, { agentId, runId });
    };
    const result = await outcome(await retry(issueId, failedRunId));
    expect(result).toEqual({ ...answered, replies: [posted, ...extra] });
  }, 60_000);

  // The agent posts one text and closes with another that shares lines with it. The server never cuts inside a text.
  const sharedLines = {
    "code blocks": ["Here is the config:\n```yaml\nport: 80\n```", "And the start command:\n```sh\nnpm start\n```\nShall I deploy it?"],
    tables: ["Pages:\n\n| Item | State |\n| --- | --- |\n| Home | ready |",
      "Files:\n\n| Item | State |\n| --- | --- |\n| Logo | missing |\n\nShall I ask for the logo?"],
    JSON: ["```json\n{\n  \"port\": 80\n}\n```", "Use this one for the test server:\n```json\n{\n  \"port\": 81\n}\n```\nShall I save it?"],
    checks: ["Build 18\nTests: passed\nLint: passed", "Build 19\nTests: failed\nLint: passed\n\nShall I repair the tests?"],
    "yes and no": ["**Is the report ready?**\nYes.", "**Is the appendix ready?**\nYes.\n\nWhich format?"],
    headings: ["## Report\n**Status**\nReady.\n**Next step**\nI send it today.",
      "## Appendix\n**Status**\nTwo tables are missing.\n**Next step**\nPlease send me the tables."],
  };
  it.each(Object.entries(sharedLines).flatMap(([shape, [posted, closing]]) => ["final", "summary", "split"].flatMap(message =>
    ["its own wake", "a Retry"].map(brings => ({ shape, posted: posted!, closing: closing!, message, brings })))))(
    "shows a closing text whole after a post with some of its lines ($shape, $message, $brings)", async ({ posted, closing, message, brings }) => {
      const issueId = await task();
      const failedRunId = brings === "a Retry" ? (await savedMessage(issueId)).failedRunId : null;
      const last = closing.lastIndexOf("\n");
      final = message === "final" ? closing : message === "summary" ? null : closing.slice(0, last).trim();
      summary = message === "split" ? closing.slice(last + 1) : closing;
      beforeReport = async runId => { await issueService(db).addComment(issueId, posted, { agentId, runId }); };
      const runId = failedRunId ? await retry(issueId, failedRunId) : (await wake(issueId, await write(issueId)))!.id;
      await quiet();
      expect(await outcome(runId)).toEqual({ ...(failedRunId ? answered : shown),
        replies: [posted, message === "split" ? `${final}\n\n${summary}` : closing] });
    }, 60_000);

  it.each([
    { what: "an answer and a question in one text", posted: "Report:\nDone.", closing: "Done.\n\nWhich format?" },
    { what: "the same block with its indentation corrected", posted: "```yaml\nserver:\nport: 80\n```", closing: "```yaml\nserver:\n  port: 80\n```" },
  ])("repeats a text that is not posted whole, as written ($what)", async ({ posted, closing }) => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    final = summary = closing;
    beforeReport = async runId => { await issueService(db).addComment(issueId, posted, { agentId, runId }); };
    expect(await outcome(await retry(issueId, failedRunId))).toEqual({ ...answered, replies: [posted, closing] });
  }, 60_000);

  it("shows the closing text of a run that a comment starts as before, whatever that run posted", async () => {
    const issueId = await task();
    summary = "Which format?";
    beforeReport = async runId => { await issueService(db).addComment(issueId, "Report:\nDone.", { agentId, runId }); };
    const run = await wake(issueId, await write(issueId));
    await quiet();
    expect(await outcome(run!.id)).toEqual({ ...shown, replies: ["Report:\nDone.", "Done.\n\nWhich format?"] });
  }, 60_000);

  it("shows only what is new when a finished dependency brings an answered message again", async () => {
    const { issueId, blockerId } = await blockedTask();
    const { commentId } = await savedMessage(issueId);
    expect(await outcome(await finishDependency(issueId, blockerId))).toEqual(answered);
    summary = "Which format?";
    expect(await outcome(await finishDependency(issueId, blockerId, [commentId]))).toEqual({ ...answered, replies: ["Which format?"] });
  }, 60_000);

  it("shows a question again that the run asked before the person's follow-up", async () => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    const before = "The report is ready.\nShall I send it?";
    onTurn = async runId => { await issueService(db).addComment(issueId, before, { agentId, runId }); };
    steer = { answer: "after input", send: async () => { await wake(issueId, await write(issueId, "Yes. And the appendix?")); } };
    final = "The appendix is ready.";
    summary = "Shall I send it?";
    expect(await outcome(await retry(issueId, failedRunId))).toEqual({ ...answered, replies: [before, `${final}\n\n${summary}`] });
  }, 60_000);

  /** An automatic wake (a child task ended) that joins the run at work. It clears that run's own wake input. */
  async function joinAutomatically(issueId: string, runId: string) {
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_children_completed",
      payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId, wakeReason: "issue_children_completed" } });
    expect((await contextOf(runId)).paperclipWake ?? {}).not.toHaveProperty("comments");
  }

  it.each(["before steer", "before input", "after input"] as const)(
    "counts a steer only if it reached the same turn before the answer (answer %s)", async answer => {
      const issueId = await task();
      const { commentId, failedRunId } = await savedMessage(issueId);
      let second = "";
      steer = { answer, send: async () => {
        second = await write(issueId, "And the appendix?");
        await wake(issueId, second);
      } };
      const runId = await retry(issueId, failedRunId);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run!.contextSnapshot?.firstTurnQueuedInput).toMatchObject({ runId, commentIds: [commentId] });
      expect(run!.resultJson?.queuedSteeringAcknowledgements).toMatchObject({ [second]: { status: "acknowledged" } });
      expect(await outcome(runId)).toEqual(answer === "after input" ? answered : quietly);
    }, 60_000);

  const reportProgress = (issueId: string, runId: string, body: string) =>
    new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
      tool: "report_progress", callId: randomUUID(), arguments: { body, idempotencyKey: "progress" },
    });

  it.each(["nothing", "Checking.", "Done."])("distinguishes a prior answer from a progress report on redelivery (reported: %s)", async reported => {
    const { issueId, blockerId } = await blockedTask();
    const { commentId } = await savedMessage(issueId);
    const progressOnly = reported === "Checking.";
    if (reported !== "nothing") beforeReport = async runId => {
      await reportProgress(issueId, runId, reported);
      if (progressOnly) await requestFormat(issueId, runId);
    };
    const first = await finishDependency(issueId, blockerId);
    expect(await outcome(first)).toMatchObject({ status: "succeeded", replies: [progressOnly ? "Checking." : "Done."] });
    if (progressOnly) {
      await db.update(issueThreadInteractions).set({ status: "dismissed", dismissedAt: new Date() })
        .where(eq(issueThreadInteractions.sourceRunId, first));
      await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    }
    beforeReport = async () => {};
    steer = { answer: "after input", send: async () => { await wake(issueId, commentId); } };
    const next = await finishDependency(issueId, blockerId);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next));
    expect(run!.resultJson?.queuedSteeringAcknowledgements).toMatchObject({ [commentId]: { status: "acknowledged" } });
    expect(await outcome(next)).toEqual(progressOnly ? answered : quietly);
  }, 60_000);

  const providers = { codex: { provider: "codex" }, pi: { provider: "pi_rpc", model: "openai-codex/gpt-5.6" } };
  const runOn = (provider: keyof typeof providers) =>
    db.update(agents).set({ status: "idle", adapterConfig: providers[provider] }).where(eq(agents.id, agentId));

  /** The time of an attempt that Paperclip planned after "model at capacity" has come. */
  async function plannedAttempt() {
    await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 10 * 60_000));
    await heartbeat.resumeQueuedRuns();
    await quiet();
  }

  async function addColleague() {
    const id = randomUUID();
    await db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active",
      membershipRole: "owner" });
    return id;
  }

  it.each([
    { clicks: ["nobody", "nobody"], expected: answered },
    { clicks: ["author"], expected: answered },
    { clicks: ["colleague"], expected: quietly },
    { clicks: ["colleague", "nobody"], expected: quietly },
    // The author's later click replaces the copied actor, not the click on the previous attempt.
    { clicks: ["colleague", "author"], expected: quietly },
  ])("checks who pressed Retry now after each capacity failure: $clicks", async ({ clicks, expected }) => {
    const issueId = await task();
    failures = clicks.map(() => "capacity");
    await wake(issueId, await write(issueId));
    await quiet();
    for (const click of clicks) {
      const scheduled = await latestRun(issueId);
      expect(scheduled.status).toBe("scheduled_retry");
      if (click === "nobody") {
        await plannedAttempt();
      } else {
        const actorId = click === "author" ? userId : await addColleague();
        expect(await heartbeat.retryScheduledRetryNow({ issueId, actor: { actorType: "user", actorId } }))
          .toMatchObject({ outcome: "promoted", scheduledRetry: { runId: scheduled.id } });
        await heartbeat.resumeQueuedRuns();
        await quiet();
      }
    }
    const { id } = await latestRun(issueId);
    expect(await openingOf(id)).toEqual([]);
    expect(await outcome(id)).toEqual(expected);
  }, 60_000);

  // The turn that got the message fails, and so do later attempts. `then`: the person presses Retry, a planned attempt
  // comes due, or the person presses Retry while the agent has no model, so that attempt cannot start.
  type Next = "Retry" | "planned" | "Retry that cannot start";
  const laterAttempts: Array<{ name: string; on: "codex" | "pi"; fails: TurnError[]; then: Next[] }> = [
    ...(["codex", "pi"] as const).flatMap(on => [
      { name: "the automatic attempt", on, fails: ["error" as const], then: [] },
      { name: "a second Retry", on, fails: Array<TurnError>(4).fill("error"), then: ["Retry" as const, "Retry" as const] },
    ]),
    { name: "the automatic attempt after a failed Retry", on: "codex", fails: ["error", "error", "error"], then: ["Retry"] },
    { name: "a Retry after one that could not start", on: "pi", fails: ["error", "error"], then: ["Retry that cannot start", "Retry"] },
    { name: "the planned attempt after 'at capacity'", on: "codex", fails: ["capacity"], then: ["planned"] },
    { name: "a Retry after 'at capacity'", on: "codex", fails: ["capacity", "capacity", "capacity"], then: ["planned", "planned", "Retry"] },
    // A planned attempt copies the context of the Retry before it, with that Retry's id.
    { name: "the planned attempt after a Retry 'at capacity'", on: "codex", fails: ["error", "error", "capacity"], then: ["Retry", "planned"] },
    { name: "a second Retry after one 'at capacity'", on: "codex", fails: ["error", "error", "capacity", "capacity", "capacity"],
      then: ["Retry", "planned", "planned", "Retry"] },
  ];
  it.each(laterAttempts)("shows the answer of $name once ($on)", async ({ on, fails, then }) => {
    await runOn(on);
    const issueId = await task();
    const commentId = await write(issueId);
    failures = [...fails];
    await wake(issueId, commentId);
    await quiet();
    for (const next of then) {
      const last = await latestRun(issueId);
      if (next === "planned") {
        expect(last.status).toBe("scheduled_retry");
        await plannedAttempt();
        continue;
      }
      expect(last.status).toBe("failed");
      if (next === "Retry that cannot start") await configure();
      const runId = await retry(issueId, last.id);
      if (next === "Retry that cannot start") {
        expect((await outcome(runId)).status).toBe("failed");
        await runOn(on);
      }
    }
    expect(failures).toEqual([]);
    const { id } = await latestRun(issueId);
    expect(await openingOf(id)).toEqual([]);
    expect(await outcome(id)).toEqual(answered);
    // The same message comes again: the answer is there already.
    const again = await wake(issueId, commentId);
    await quiet();
    expect((await outcome(again!.id)).replies).toEqual([]);
    expect((await agentReplies(issueId)).filter(body => body === "Done.")).toHaveLength(1);
  }, 60_000);

  async function limitedTask(on: keyof typeof providers) {
    const [agent] = await db.insert(agents).values({ companyId, name: `Limited ${randomUUID()}`, role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: providers[on], runtimeConfig: {}, permissions: {} }).returning();
    agentId = agent!.id;
    const issueId = await task();
    const commentId = await write(issueId);
    return { issueId, commentId };
  }

  /** The turn that got the message fails at the usage limit. Paperclip holds its automatic attempt back before any work,
   * which saves it as cancelled, and plans the next one for the reset. An agent of its own: a limit counts for all its tasks. */
  async function heldAtLimit(on: keyof typeof providers = "codex") {
    const { issueId, commentId } = await limitedTask(on);
    failures = ["limit"];
    await wake(issueId, commentId);
    await quiet();
    await expectHeld(issueId);
    return { issueId, commentId };
  }

  /** The planned attempt waits behind a run that Paperclip held back at the limit. */
  async function expectHeld(issueId: string) {
    const planned = await latestRun(issueId);
    expect(planned.status).toBe("scheduled_retry");
    const [held] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, planned.retryOfRunId!));
    expect(held).toMatchObject({ status: "cancelled", errorCode: "provider_limit_wait" });
    return planned;
  }

  /** The provider takes work again: a run that the person starts by hand on another task succeeds, which ends the limit. */
  async function limitEnds() {
    const other = await task();
    const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: other },
      contextSnapshot: { issueId: other, taskKey: other } });
    await quiet();
    expect((await outcome(run!.id)).status).toBe("succeeded");
  }

  async function retryNow(issueId: string, actorId: string) {
    expect(await heartbeat.retryScheduledRetryNow({ issueId, actor: { actorType: "user", actorId } }))
      .toMatchObject({ outcome: "promoted" });
    await heartbeat.resumeQueuedRuns();
    await quiet();
  }

  // "too early": the limit still holds, so Paperclip holds that attempt back too and plans another one.
  it.each([
    { waits: "nobody clicks", on: "codex", expected: answered },
    { waits: "nobody clicks", on: "pi", expected: answered },
    { waits: "the author presses Retry now", on: "codex", expected: answered },
    { waits: "the author presses Retry now too early", on: "codex", expected: answered },
    { waits: "a colleague presses Retry now", on: "codex", expected: quietly },
    { waits: "a colleague presses Retry now too early", on: "codex", expected: quietly },
  ] as const)("shows the answer after a usage limit unless a colleague started the attempt ($waits, $on)", async ({ waits, on, expected }) => {
    const { issueId, commentId } = await heldAtLimit(on);
    const actorId = waits.startsWith("a colleague") ? await addColleague() : userId;
    if (waits.endsWith("too early")) {
      await retryNow(issueId, actorId);
      await expectHeld(issueId);
    }
    await limitEnds();
    if (waits.endsWith("Retry now")) await retryNow(issueId, actorId);
    else await plannedAttempt();
    const { id } = await latestRun(issueId);
    expect(await openingOf(id)).toEqual([]);
    expect(await outcome(id)).toEqual(expected);
    if (expected === quietly) return;
    const again = await wake(issueId, commentId);
    await quiet();
    expect((await outcome(again!.id)).replies).toEqual([]);
    expect((await agentReplies(issueId)).filter(body => body === "Done.")).toHaveLength(1);
  }, 60_000);

  it.each(["changed", "deleted"])("stays quiet when the message is %s while the usage limit holds the attempt back", async change => {
    const { issueId, commentId } = await heldAtLimit();
    if (change === "deleted") await issueService(db).tombstoneComment(commentId, { actorType: "user", userId });
    else await db.update(issueComments).set({ body: "Different request", updatedAt: new Date() }).where(eq(issueComments.id, commentId));
    await limitEnds();
    await plannedAttempt();
    expect(await outcome((await latestRun(issueId)).id)).toEqual(quietly);
  }, 60_000);

  it.each(["the person stops the waiting attempt", "the agent is paused when the attempt comes due"])(
    "shows the answer after a usage limit when %s and the person then presses Retry", async ends => {
      const { issueId } = await heldAtLimit();
      const { id } = await latestRun(issueId);
      await limitEnds();
      if (ends.startsWith("the person")) {
        // As the board's Stop does (routes/agents.ts).
        const stopped = await heartbeat.cancelRun(id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
        await confirmNeverStartedStop(db, stopped!);
      } else {
        await db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, agentId));
        await plannedAttempt();
        await db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, agentId));
      }
      expect((await outcome(id)).status).toBe("cancelled");
      const runId = await retry(issueId, id);
      expect(await openingOf(runId)).toEqual([]);
      expect(await outcome(runId)).toEqual(answered);
    }, 60_000);

  /** The limit ended the last turn without a report. Paperclip then presses the person's Retry itself, once the reset
   * that the provider named is over (provider-limit-resume.ts). */
  async function requestAfterReset(issueId: string) {
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_USAGE_LIMIT)));
    const asked = await requestProviderLimitResumeRetry(db, { companyId, actionId: hold!.id }, new Date(Date.now() + 6 * 60_000));
    if (!asked.requested) throw new Error(`Paperclip did not press Retry: ${JSON.stringify(asked)}`);
    return asked.requestId;
  }

  async function retryAfterReset(issueId: string) {
    await heartbeat.resumeTaskRetry(companyId, await requestAfterReset(issueId));
    await quiet();
  }

  // A click can join a pending Retry before dispatch. Both people get the same request, not two runs.
  async function joinRetry(issueId: string, requestId: string, actorId: string) {
    const click = await requestTaskRetry({ db, companyId, issueId, idempotencyKey: randomUUID(), actorSource: "session",
      observedRunId: (await latestRun(issueId)).id, actorId });
    expect(click).toMatchObject({ accepted: true, requestId });
    await heartbeat.resumeTaskRetry(companyId, requestId);
    await quiet();
  }

  it.each([
    { first: "error", next: "answer" },
    { first: "error", next: "limitWithoutReport" },
    { first: "error", next: "limit" },
    { first: "limitWithoutReport", next: "limitWithoutReport" },
  ] as const)("shows one answer when a colleague joins the author's pending Retry ($first then $next)", async ({ first, next }) => {
    const { issueId, commentId } = await limitedTask("codex");
    failures = first === "error" ? ["error", "error"] : [first];
    await wake(issueId, commentId);
    await quiet();
    expect(failures).toEqual([]);
    const source = await latestRun(issueId);
    expect(source.status).toBe("failed");
    const pending = await requestTaskRetry({ db, companyId, issueId, idempotencyKey: randomUUID(), actorSource: "session",
      observedRunId: source.id, actorId: userId });
    expect(pending.accepted).toBe(true);
    expect(pending.requestId).toBeTruthy();
    if (next !== "answer") failures = [next];
    await joinRetry(issueId, pending.requestId!, await addColleague());
    if (next === "limit") {
      await expectHeld(issueId);
      await limitEnds();
      await plannedAttempt();
    } else if (next === "limitWithoutReport") {
      expect(await latestRun(issueId)).toMatchObject({ status: "failed", errorCode: NATIVE_PROVIDER_USAGE_LIMIT });
      await retryAfterReset(issueId);
    }
    const { id } = await latestRun(issueId);
    expect(await openingOf(id)).toEqual([]);
    expect(await outcome(id)).toEqual(answered);
    expect((await agentReplies(issueId)).filter(body => body === "Done.")).toHaveLength(1);
  }, 60_000);

  it.each([
    { before: "nobody clicks", on: "codex", expected: answered },
    { before: "nobody clicks", on: "pi", expected: answered },
    { before: "the limit is met again", on: "codex", expected: answered },
    { before: "the author's Retry had met the limit", on: "codex", expected: answered },
    { before: "a colleague's Retry had met the limit", on: "codex", expected: quietly },
    { before: "the author presses Retry while Paperclip's own waits", on: "codex", expected: answered },
    { before: "a colleague presses Retry while Paperclip's own waits", on: "codex", expected: answered },
    { before: "the message is changed", on: "codex", expected: quietly },
    { before: "the message is deleted", on: "codex", expected: quietly },
  ] as const)("shows the answer when Paperclip presses Retry after a usage limit unless a colleague started the Retry ($before, $on)", async ({ before, on, expected }) => {
    const { issueId, commentId } = await limitedTask(on);
    const retried = before.endsWith("Retry had met the limit");
    failures = retried ? ["error", "error", "limitWithoutReport"]
      : before === "the limit is met again" ? ["limitWithoutReport", "limitWithoutReport"] : ["limitWithoutReport"];
    await wake(issueId, commentId);
    await quiet();
    if (retried) await retry(issueId, (await latestRun(issueId)).id, before.startsWith("a colleague") ? await addColleague() : userId);
    if (before === "the limit is met again") await retryAfterReset(issueId);
    if (before === "the message is deleted") await issueService(db).tombstoneComment(commentId, { actorType: "user", userId });
    if (before === "the message is changed") await db.update(issueComments).set({ body: "Different request", updatedAt: new Date() })
      .where(eq(issueComments.id, commentId));
    expect(failures).toEqual([]);
    expect(await latestRun(issueId)).toMatchObject({ status: "failed", errorCode: NATIVE_PROVIDER_USAGE_LIMIT });
    if (before.endsWith("while Paperclip's own waits")) {
      const requestId = await requestAfterReset(issueId);
      await joinRetry(issueId, requestId, before.startsWith("a colleague") ? await addColleague() : userId);
    } else await retryAfterReset(issueId);
    const { id } = await latestRun(issueId);
    expect(await openingOf(id)).toEqual([]);
    expect(await outcome(id)).toEqual(expected);
    if (expected === quietly) return;
    const again = await wake(issueId, commentId);
    await quiet();
    expect((await outcome(again!.id)).replies).toEqual([]);
    expect((await agentReplies(issueId)).filter(body => body === "Done.")).toHaveLength(1);
  }, 60_000);

  it.each(["the failed turn", "the automatic attempt"].flatMap(poster => ["Part one.", "Part one.\nDone."].map(posted => ({ poster, posted }))))(
    "adds to what $poster posted only a text that is not there yet ('$posted')", async ({ poster, posted }) => {
      const issueId = await task();
      failures = ["error", "error"];
      let turns = 0;
      beforeReport = async runId => {
        if (turns++ === (poster === "the failed turn" ? 0 : 1)) await issueService(db).addComment(issueId, posted, { agentId, runId });
      };
      await wake(issueId, await write(issueId));
      await quiet();
      expect(await agentReplies(issueId)).toContain(posted);
      const runId = await retry(issueId, (await latestRun(issueId)).id);
      expect(await outcome(runId)).toEqual(posted === "Part one." ? answered : quietly);
    }, 60_000);

  it.each(["no message", "a message answered before", "a message deleted since", "another person's Retry"] as const)(
    "stays quiet after a failed turn (%s)", async reason => {
      const issueId = await task();
      const assign = async () => {
        await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } });
        await quiet();
      };
      if (reason === "no message") {
        failures = ["error"];
        await assign();
      } else if (reason === "a message answered before") {
        await wake(issueId, await write(issueId));
        await quiet();
        failures = ["error"];
        final = summary = "Nothing new.";
        await assign();
      } else if (reason === "a message deleted since") {
        // An older question must not take its place.
        await write(issueId, "Is the appendix ready?");
        const commentId = await write(issueId);
        failures = ["error", "error"];
        await wake(issueId, commentId);
        await quiet();
        await issueService(db).tombstoneComment(commentId, { actorType: "user", userId });
        await retry(issueId, (await latestRun(issueId)).id);
      } else {
        const colleague = await addColleague();
        failures = ["error", "error"];
        await wake(issueId, await write(issueId));
        await quiet();
        await retry(issueId, (await latestRun(issueId)).id, colleague);
      }
      expect(failures).toEqual([]);
      expect(await outcome((await latestRun(issueId)).id)).toEqual(quietly);
    }, 60_000);

  // A Stop ends the turn without an answer. The person's own Retry asks for it again. Somebody else's does not.
  it.each([
    { stopped: "the first turn", then: "the author presses Retry", shows: true },
    { stopped: "the automatic attempt", then: "the author presses Retry", shows: true },
    { stopped: "the first turn", then: "the author presses Retry twice, and the first one fails", shows: true },
    { stopped: "the first turn, by a colleague", then: "the author presses Retry", shows: true },
    { stopped: "the first turn", then: "a colleague presses Retry", shows: false },
    { stopped: "the first turn", then: "the author deletes the message and presses Retry", shows: false },
    { stopped: "the first turn", then: "the author writes again while the Retry works", shows: false },
  ])("shows the answer after a Stop only to the person's own Retry ($stopped; $then)", async ({ stopped, then, shows }) => {
    const issueId = await task();
    await runOn("pi");
    const release = gate();
    let working = false;
    failures = stopped === "the automatic attempt" ? ["error"] : [];
    beforeReport = async runId => {
      if (failed.has(runId)) return;
      working = true;
      await release.opened;
    };
    const commentId = await write(issueId);
    await wake(issueId, commentId);
    await waitForCondition("the turn to start", async () => { await settled(); return working; }, 30_000);
    const { id } = await latestRun(issueId);
    await heartbeat.cancelRun(id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user",
      cancelledByUserId: stopped.endsWith("colleague") ? await addColleague() : userId } });
    release.open();
    await quiet();
    expect((await outcome(id)).status).toBe("cancelled");
    beforeReport = async () => { if (then.includes("writes again")) await write(issueId, "And the appendix?"); };
    if (then.includes("deletes")) await issueService(db).tombstoneComment(commentId, { actorType: "user", userId });
    if (then.includes("twice")) {
      failures = ["error", "error"];
      await retry(issueId, id);
      expect(failures).toEqual([]);
    }
    const runId = await retry(issueId, (await latestRun(issueId)).id, then.startsWith("a colleague") ? await addColleague() : userId);
    expect(await openingOf(runId)).toEqual([]);
    expect(await outcome(runId)).toEqual(shows ? answered : quietly);
  }, 60_000);

  /** Another task holds the agent's only slot until `arrive` has sent its wakes. */
  async function whileBusy<T>(arrive: () => Promise<T>) {
    const started = gate(), release = gate();
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    const other = await task();
    let holder = "";
    onTurn = async runId => {
      if (holder) return;
      holder = runId;
      started.open();
      await release.opened;
    };
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: other }, contextSnapshot: { issueId: other, taskKey: other } });
    await started.opened;
    const arrived = await arrive();
    release.open();
    await quiet();
    return arrived;
  }

  it("shows one answer to a saved message and one that joins its Retry before the start", async () => {
    const issueId = await task();
    const { commentId, failedRunId } = await savedMessage(issueId);
    const { runId, second } = await whileBusy(async () => {
      const runId = await pressRetry(issueId, failedRunId);
      const second = await write(issueId, "And the appendix?");
      await wake(issueId, second);
      return { runId, second };
    });
    expect(await openingOf(runId)).toEqual([commentId, second]);
    expect(await outcome(runId)).toEqual(answered);
    expect(await agentReplies(issueId)).toEqual(["Done."]);
  }, 60_000);

  it.each(["codex", "pi"] as const)("shows the answer to a message that joins a finished dependency's run before the start (%s)", async provider => {
    await runOn(provider);
    const { issueId, blockerId } = await blockedTask();
    const { runId, commentId } = await whileBusy(async () => {
      const runId = await resolveDependency(issueId, blockerId);
      const commentId = await write(issueId);
      await wake(issueId, commentId);
      return { runId, commentId };
    });
    expect(await openingOf(runId)).toEqual([commentId]);
    expect(await outcome(runId)).toEqual(answered);
  }, 60_000);

  it("shows the answer to a message in the opening after an automatic wake joins the running run", async () => {
    const { issueId, blockerId } = await blockedTask();
    const runId = await whileBusy(async () => {
      const runId = await resolveDependency(issueId, blockerId);
      await wake(issueId, await write(issueId));
      beforeReport = async id => { if (id === runId) await joinAutomatically(issueId, id); };
      return runId;
    });
    expect(await outcome(runId)).toEqual(answered);
  }, 60_000);

  it("shows the answer when recovery starts a new run for the message of a run that was cut off", async () => {
    const issueId = await task();
    const commentId = await write(issueId);
    let cutOff = "", recovered = "";
    onTurn = async runId => { if (cutOff && runId !== cutOff) recovered = runId; };
    beforeReport = async runId => {
      cutOff ||= runId;
      if (runId === cutOff) throw new Error("The provider was lost");
    };
    await wake(issueId, commentId);
    await quiet();
    // The later restart passes give the session up; the server then records one fresh run and starts it.
    sessionGone = true;
    for (const minutes of [20, 40]) {
      await heartbeat.recoverNativeRunsAfterRestart(new Date(Date.now() + minutes * 60_000), [cutOff]);
      await quiet();
    }
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await quiet();
    expect((await wakeOf(recovered)).reason).toBe("issue_recovery_action_restored");
    expect(await openingOf(recovered)).toEqual([commentId]);
    expect(await outcome(recovered)).toEqual(answered);
    expect(await agentReplies(issueId)).toEqual(["Done."]);
  }, 60_000);

  it.each(["codex", "pi"] as const)("shows the answer to a message saved during a pause that a finished dependency brings (%s)", async provider => {
    await runOn(provider);
    const { issueId, blockerId } = await blockedTask();
    await wake(issueId, await write(issueId, "First."));
    await quiet();
    await db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, agentId));
    const commentId = await write(issueId);
    await wake(issueId, commentId).catch(() => null);
    await db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, agentId));
    const runId = await finishDependency(issueId, blockerId);
    expect(await openingOf(runId)).toEqual([commentId]);
    expect(await outcome(runId)).toEqual(answered);
  }, 60_000);

  it.each(["codex", "pi"] as const)("does not repeat the answer of a message's own run when a later run gets it again (%s)", async provider => {
    await runOn(provider);
    const issueId = await task();
    const commentId = await write(issueId);
    const first = await wake(issueId, commentId);
    await quiet();
    expect(await outcome(first!.id)).toEqual(shown);
    let later = "";
    onTurn = async runId => { later = runId; };
    steer = { answer: "after input", send: async () => { await wake(issueId, commentId); } };
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } });
    await quiet();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, later));
    expect(run!.resultJson?.queuedSteeringAcknowledgements).toMatchObject({ [commentId]: { status: "acknowledged" } });
    expect(await outcome(later)).toEqual(quietly);
    expect(await agentReplies(issueId)).toEqual(["Done."]);
  }, 60_000);

  it("adds only what is new when the message's own wake comes twice", async () => {
    const issueId = await task();
    const commentId = await write(issueId);
    const outcomes = [];
    for (summary of ["Done.", "Done.", "Which format?"]) {
      const run = await wake(issueId, commentId);
      await quiet();
      outcomes.push((await outcome(run!.id)).replies);
    }
    expect(outcomes).toEqual([["Done."], [], ["Which format?"]]);
  }, 60_000);

  it.each(["separate", "one final", "one summary"])("adds nothing when a third wake of a message brings what the first two posted (%s)", async shape => {
    const issueId = await task();
    const commentId = await write(issueId);
    const outcomes = [];
    for (const closing of ["Done.", "Which format?", "Which format?"]) {
      const whole = closing === "Done." ? closing : `Done.\n\n${closing}`;
      final = shape === "separate" ? "Done." : shape === "one final" ? whole : null;
      summary = shape === "separate" ? closing : whole;
      const run = await wake(issueId, commentId);
      await quiet();
      const { replies, ...rest } = await outcome(run!.id);
      expect({ ...rest, replies: ["Done."] }).toEqual(shown);
      outcomes.push(replies);
    }
    expect(outcomes).toEqual([["Done."], [shape === "separate" ? "Which format?" : "Done.\n\nWhich format?"], []]);
  }, 60_000);

  /** The server stopped after the decision, before the run's presentation was recorded. Background recovery does it again. */
  async function recoverPresentation(issueId: string, runId: string) {
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'presentationDecision'` })
      .where(eq(heartbeatRuns.id, runId));
    const pending = () => readNativeResponsePresentationCandidates(db, { companyId, issueId, runId });
    expect(await pending()).toMatchObject([{ id: runId }]);
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    // Settled, also when there was nothing to add: the worker does not come back to it.
    expect(await pending()).toEqual([]);
  }

  it.each([
    { shape: "the same text twice, then a question", turns: [["Done.", "Done."], ["Done.", "Done."], ["Done.", "Which format?"]],
      shows: [["Done."], [], ["Which format?"]] },
    { shape: "separate", turns: [["Done.", "Done."], ["Done.", "Which format?"], ["Done.", "Which format?"]],
      shows: [["Done."], ["Which format?"], []] },
    { shape: "one final", turns: [["Done.", "Done."], ["Done.\n\nWhich format?", "Which format?"], ["Done.\n\nWhich format?", "Which format?"]],
      shows: [["Done."], ["Done.\n\nWhich format?"], []] },
    { shape: "one summary", turns: [[null, "Done."], [null, "Done.\n\nWhich format?"], [null, "Done.\n\nWhich format?"]],
      shows: [["Done."], ["Done.\n\nWhich format?"], []] },
    { shape: "a provider that names no final message", unnamed: true, turns: [["Done, see the table.", "Done."], ["Done, see the table.", "Done."]],
      shows: [["Done."], []] },
  ])("adds nothing in recovery that earlier wakes of the message posted ($shape)", async ({ turns, shows, unnamed }) => {
    if (unnamed) channel = "unknown";
    const issueId = await task();
    const commentId = await write(issueId);
    const outcomes = [];
    for (const turn of turns) {
      final = turn[0]!;
      summary = turn[1]!;
      const run = await wake(issueId, commentId);
      await quiet();
      await recoverPresentation(issueId, run!.id);
      outcomes.push((await outcome(run!.id)).replies);
    }
    expect(outcomes).toEqual(shows);
  }, 60_000);

  // The decision posts nothing while an earlier run's card or an approval holds the task. The run's presentation shows
  // the answer then, and it must see what earlier runs with the same message already show.
  const holds = {
    "an earlier run's card": { decision: "board_response_wait_superseded", hold: async (issueId: string) => {
      beforeReport = runId => requestFormat(issueId, runId);
      const run = await wake(issueId, await write(issueId, "Write the report."));
      await quiet();
      expect((await outcome(run!.id)).replies).toEqual([]);
      beforeReport = async () => {};
    } },
    "an approval": { decision: "governed_response_waiting", hold: async (issueId: string) => {
      const [approval] = await db.insert(approvals).values({ companyId, type: "hire_agent", status: "pending", payload: { name: "Editor" } }).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id });
    } },
  };
  it.each(Object.entries(holds).flatMap(([held, { decision, hold }]) => ["live", "recovery"].map(path => ({ held, decision, hold, path }))))(
    "shows an answer once for each message while $held holds the task ($path)", async ({ decision, hold, path }) => {
      const issueId = await task();
      await hold(issueId);
      const first = await write(issueId), second = await write(issueId, "Is the appendix ready?");
      const outcomes = [];
      for (const [commentId, closing] of [[first, "Done."], [first, "Done."], [first, "Which format?"], [second, "Done."], [second, "Done."]] as const) {
        final = summary = closing;
        const run = await wake(issueId, commentId);
        await quiet();
        if (path === "recovery") await recoverPresentation(issueId, run!.id);
        const { replies, ...rest } = await outcome(run!.id);
        expect(rest).toEqual({ status: "succeeded", phase: "committed", decision });
        outcomes.push(replies);
      }
      expect(outcomes).toEqual([["Done."], [], ["Which format?"], ["Done."], []]);
    }, 60_000);

  it.each([
    ["Send at 11:30 UTC?", "1:30 UTC?", "Send at 11:30 UTC?\n\n1:30 UTC?"],
    ["Should I resend?", "send?", "Should I resend?\n\nsend?"],
    ["Use shipping", "ship", "Use shipping\n\nship"],
    ["Send 120", "12", "Send 120\n\n12"],
    ["Send at 1:30 UTC?!", "1:30 UTC?", "Send at 1:30 UTC?!\n\n1:30 UTC?"],
    ["11:30 UTC?\nOr 1:30   UTC? instead?", "1:30\nUTC?", "11:30 UTC?\nOr 1:30   UTC? instead?"],
  ])("omits only a whole summary in the final '%s'", async (answer, question, body) => {
    const issueId = await task();
    final = answer;
    summary = question;
    const run = await wake(issueId, await write(issueId));
    await quiet();
    expect(await outcome(run!.id)).toEqual({ ...shown, replies: [body] });
  });

  // The agent answers in its closing message and asks only in the closing summary. The person must see both, whether
  // the decision posts them (nothing in the way) or the run's presentation does.
  const inTheWay = { ...holds, "a newer message": { decision: "board_response_wait_superseded", hold: async (issueId: string) => {
    beforeReport = async () => { await write(issueId, "And the appendix?"); };
  } } };
  it.each(Object.entries(inTheWay).flatMap(([what, { decision, hold }]) => ["live", "recovery"].map(path => ({ what, decision, hold, path }))))(
    "shows a question that stands only in the closing summary when $what is in the way ($path)", async ({ decision, hold, path }) => {
      const issueId = await task();
      await hold(issueId);
      const commentId = await write(issueId);
      const outcomes = [];
      for (const turn of [["Done.", "Which format?"], ["Done.", "Shall I send it?"], ["Done.", "Shall I send it?"],
        ["Two files.\n\nShall I zip them?", "Shall I\nzip them?"], ["Send at 11:30 UTC?", "1:30 UTC?"]] as const) {
        [final, summary] = turn;
        const run = await wake(issueId, commentId);
        await quiet();
        if (path === "recovery") {
          // The server stopped right after the decision: nothing of this run is on the task yet.
          await db.delete(issueComments).where(eq(issueComments.createdByRunId, run!.id));
          await recoverPresentation(issueId, run!.id);
        }
        const { replies, ...rest } = await outcome(run!.id);
        expect(rest).toEqual({ status: "succeeded", phase: "committed", decision });
        const [saved] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        // The task's page pairs a comment with the run's final message by this source.
        outcomes.push([...replies, (saved!.resultJson!.presentationDecision as { chosenSource: string }).chosenSource]);
      }
      expect(outcomes).toEqual([["Done.\n\nWhich format?", "final_agent_message"], ["Shall I send it?", "semantic_result_summary"],
        ["none"], ["Two files.\n\nShall I zip them?", "final_agent_message"],
        ["Send at 11:30 UTC?\n\n1:30 UTC?", "final_agent_message"]]);
    }, 60_000);

  // The agent also posts a comment of its own in that run. It stands for the closing text only as far as it holds it.
  it.each(Object.entries(inTheWay).flatMap(([what, { decision, hold }]) => ["live", "recovery", "recovery after the comment was saved"]
    .map(path => ({ what, decision, hold, path }))))(
    "shows what the agent's own comment in the run does not hold when $what is in the way ($path)", async ({ decision, hold, path }) => {
      const outcomes = [];
      for (const [own, how] of [["I read the report.", "comment"], ["Done.", "comment"], ["Report:\nDone.\n\nWhich format?", "comment"],
        ["First part:\nDone.\n\nWhich format?\nStill checking.", "progress"]] as const) {
        const issueId = await task();
        beforeReport = async () => {};
        await hold(issueId);
        const newer = beforeReport;
        let ownId = "";
        beforeReport = async runId => {
          if (how === "progress") await reportProgress(issueId, runId, own);
          else await issueService(db).addComment(issueId, own, { agentId, runId });
          [{ id: ownId }] = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.createdByRunId, runId)) as [{ id: string }];
          await newer(runId);
        };
        final = "Done.";
        summary = "Which format?";
        const run = await wake(issueId, await write(issueId));
        await quiet();
        // The server stopped right after the decision, or after it had saved the comment and before it recorded that.
        if (path === "recovery") await db.delete(issueComments).where(and(eq(issueComments.createdByRunId, run!.id), ne(issueComments.id, ownId)));
        if (path !== "live") await recoverPresentation(issueId, run!.id);
        const { replies, ...rest } = await outcome(run!.id);
        expect(rest).toEqual({ status: "succeeded", phase: "committed", decision });
        expect(replies[0]).toBe(own);
        outcomes.push(replies.slice(1));
      }
      expect(outcomes).toEqual([["Done.\n\nWhich format?"], ["Which format?"], [], ["Done.\n\nWhich format?"]]);
    }, 90_000);

  it.each((["done", "needs_review"] as const).flatMap(end => [false, true].map(held => ({ end, held }))))(
    "shows only the closing message of a run that ends $end, as before (an approval is open: $held)", async ({ end, held }) => {
      const issueId = await task();
      if (held) await holds["an approval"].hold(issueId);
      ends = end;
      summary = "Which format?";
      const run = await wake(issueId, await write(issueId));
      await quiet();
      expect(await outcome(run!.id)).toMatchObject({ status: "succeeded", phase: "committed", replies: ["Done."] });
    }, 60_000);

  it("shows the same words for a message that an earlier run only saw in the task's history", async () => {
    const issueId = await task();
    let second = "";
    beforeReport = async runId => {
      second = await write(issueId, "Is the appendix ready?");
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
        tool: "get_task_history", callId: randomUUID(), arguments: {},
      });
      await issueService(db).addComment(issueId, "Done.", { agentId, runId });
    };
    await wake(issueId, await write(issueId));
    await quiet();
    beforeReport = async () => {};
    const run = await wake(issueId, second);
    await quiet();
    expect(await outcome(run!.id)).toEqual(shown);
  }, 60_000);

  it("does not take a progress note of an earlier wake of the message for its answer", async () => {
    const issueId = await task();
    const commentId = await write(issueId);
    const note = "First part:\nDone.\nStill checking the appendix.";
    beforeReport = async runId => {
      await reportProgress(issueId, runId, note);
      await requestFormat(issueId, runId);
    };
    const first = await wake(issueId, commentId);
    await quiet();
    expect((await outcome(first!.id)).replies).toEqual([note]);
    await db.update(issueThreadInteractions).set({ status: "dismissed", dismissedAt: new Date() })
      .where(eq(issueThreadInteractions.sourceRunId, first!.id));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    beforeReport = async () => {};
    const again = await wake(issueId, commentId);
    await quiet();
    expect(await outcome(again!.id)).toEqual(shown);
  }, 60_000);

  // A progress note never stands for the answer, even with the answer's words in it. Only an identical one is reused.
  it.each([
    { brings: "its own wake", note: "First part:\nDone.\nStill checking the appendix.", extra: ["Done."] },
    { brings: "a Retry", note: "First part:\nDone.\nStill checking the appendix.", extra: ["Done."] },
    { brings: "a Retry", note: "Done.", extra: [] },
  ])("adds the answer after a progress note that is not the same text ($brings, '$note')", async ({ brings, note, extra }) => {
    const issueId = await task();
    const failedRunId = brings === "a Retry" ? (await savedMessage(issueId)).failedRunId : null;
    beforeReport = async runId => { await reportProgress(issueId, runId, note); };
    const runId = failedRunId ? await retry(issueId, failedRunId) : (await wake(issueId, await write(issueId)))!.id;
    await quiet();
    expect(await outcome(runId)).toEqual({ ...(failedRunId ? answered : shown), replies: [note, ...extra] });
  }, 60_000);

  it("adds the answer after a progress report on the same run", async () => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    beforeReport = async runId => { await reportProgress(issueId, runId, "Checking."); };
    expect(await outcome(await retry(issueId, failedRunId))).toEqual({ ...answered, replies: ["Checking.", "Done."] });
  }, 60_000);

  // Agents often ask only in the report they hand in, without a final message. The follow-up then has to reach the turn before
  // that report. It comes as a steer, or the agent finds it in the task's history and cites it.
  const ask = "Should I include the appendix?";
  it.each((["a steer", "the history"] as const).flatMap(by => [
    { by, when: "before the report", shows: true }, { by, when: "before the end of the turn", shows: true },
    { by, when: "after the report", shows: false },
    // A colleague who writes into the turn is the person it works for from then on. One whose message was only read is not.
    { by, when: "before the report, by a colleague", shows: by === "a steer" },
    { by, when: "before the report, from an outside chat", shows: false },
  ]))("shows a question without a final message only to a follow-up that came first ($by, $when)", async ({ by, when, shows }) => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    const colleague = when.endsWith("colleague") ? await addColleague() : null;
    final = null;
    summary = ask;
    let followUp = "";
    const arrive = async () => {
      const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: colleague ?? userId,
        body: "And the appendix?", ...(when.endsWith("chat") ? { metadata: { version: 1, sourceChannel: "slack", sections: [] } } : {}) }).returning();
      followUp = row!.id;
    };
    const read = async (runId: string) => {
      await arrive();
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
        tool: "get_task_history", callId: randomUUID(), arguments: {},
      });
    };
    const late = when === "after the report";
    if (when !== "before the end of the turn") handsIn = async () => {};
    if (by === "a steer") steer = { answer: late ? "before input" : "after input", send: async () => { await arrive(); await wake(issueId, followUp); } };
    else if (late) {
      // The report cites a message that the agent reads only afterwards.
      onTurn = async () => { followUp = randomUUID(); evidence = [{ ref: `comment:${followUp}` }]; };
      handsIn = async runId => {
        await db.insert(issueComments).values({ id: followUp, companyId, issueId, authorType: "user", authorUserId: userId, body: "And the appendix?" });
        await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
          tool: "get_task_history", callId: randomUUID(), arguments: {},
        });
      };
    } else onTurn = async runId => { if (followUp) return; await read(runId); evidence = [{ ref: `comment:${followUp}` }]; };
    const runId = await retry(issueId, failedRunId);
    expect(await outcome(runId)).toEqual({ ...answered, replies: shows ? [ask] : [] });
    if (!shows) return;
    // The same follow-up comes again: the question is there already.
    steer = undefined;
    const again = await wake(issueId, followUp);
    await quiet();
    expect((await outcome(again!.id)).replies).toEqual([]);
    expect(await agentReplies(issueId)).toEqual([ask]);
  }, 60_000);

  it.each([false, true])("counts a newer message read from history only with a citation (cited: %s)", async cited => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    onTurn = async runId => {
      const id = await write(issueId, "And the appendix?");
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
        tool: "get_task_history", callId: randomUUID(), arguments: {},
      });
      if (cited) evidence = [{ ref: `comment:${id}` }];
    };
    expect(await outcome(await retry(issueId, failedRunId))).toEqual(cited ? answered : quietly);
  }, 60_000);

  it.each(["final", "summary"].flatMap(message => [true, false].map(read => ({ message, read }))))(
    "does not answer an older message for a newer one that the turn read and cited and that is deleted since ($message, read: $read)",
    async ({ message, read }) => {
      const issueId = await task();
      const { failedRunId } = await savedMessage(issueId);
      if (message === "summary") final = null;
      let newer = "";
      onTurn = async runId => {
        if (!read) return;
        newer = await write(issueId, "And the appendix?");
        await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({
          tool: "get_task_history", callId: randomUUID(), arguments: {},
        });
        evidence = [{ ref: `comment:${newer}` }];
      };
      beforeReport = async () => {
        newer ||= await write(issueId, "And the appendix?");
        await issueService(db).tombstoneComment(newer, { actorType: "user", userId });
      };
      expect(await outcome(await retry(issueId, failedRunId))).toEqual(read ? quietly : answered);
    }, 60_000);

  it("stays quiet when a newer message has not reached this turn", async () => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    beforeReport = async () => { await write(issueId, "And the appendix?"); };
    expect(await outcome(await retry(issueId, failedRunId))).toEqual(quietly);
  }, 60_000);

  it("stays quiet after a finished dependency without any message", async () => {
    const { issueId, blockerId } = await blockedTask();
    await configure("openai-codex/gpt-5.6");
    expect(await outcome(await finishDependency(issueId, blockerId))).toEqual(quietly);
    // The same with an old message on the task that the run is not handed: the wake's reason alone answers nothing.
    const old = await blockedTask();
    await write(old.issueId);
    const runId = await finishDependency(old.issueId, old.blockerId);
    expect(await carriedBy(runId)).toEqual([]);
    expect(await outcome(runId)).toEqual(quietly);
  }, 60_000);

  it("stays quiet when the run that brings a saved message waits on a card it made for the person", async () => {
    const issueId = await task();
    const { failedRunId } = await savedMessage(issueId);
    beforeReport = runId => requestFormat(issueId, runId);
    expect(await outcome(await retry(issueId, failedRunId))).toMatchObject({ status: "succeeded", phase: "committed", replies: [] });
  }, 60_000);

  it("leaves a run that brings a saved message and waits on a monitor as it was", async () => {
    const { issueId, blockerId } = await blockedTask();
    await savedMessage(issueId);
    beforeReport = async runId => {
      waitsFor = "monitor";
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({ tool: "set_task_monitor",
        callId: randomUUID(), arguments: { idempotencyKey: "next-check", monitor: {
          nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Check later." } } });
    };
    expect(await outcome(await finishDependency(issueId, blockerId)))
      .toEqual({ ...answered, decision: "scheduled_monitor_waiting" });
  }, 60_000);

  it("stays quiet with only an agent's comment", async () => {
    const { issueId, blockerId } = await blockedTask();
    await configure("openai-codex/gpt-5.6");
    const [note] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent",
      authorAgentId: agentId, body: "Checking." }).returning();
    expect(await outcome(await finishDependency(issueId, blockerId, [note!.id]))).toEqual(quietly);
  }, 60_000);

  it("stays quiet when the wake requests a message of another company", async () => {
    const otherCompanyId = randomUUID();
    await db.insert(companies).values({ id: otherCompanyId, name: "Other", issuePrefix: "OTH" });
    const [otherIssue] = await db.insert(issues).values({ companyId: otherCompanyId, title: "Other" }).returning();
    const [foreign] = await db.insert(issueComments).values({ companyId: otherCompanyId, issueId: otherIssue!.id,
      authorType: "user", authorUserId: userId, body: "Another company's question" }).returning();
    const { issueId, blockerId } = await blockedTask();
    await configure("openai-codex/gpt-5.6");
    const runId = await finishDependency(issueId, blockerId, [foreign!.id]);
    expect(await carriedBy(runId)).toEqual([foreign!.id]);
    // Dispatch cancels the invalid wake before the provider can take it.
    expect(await outcome(runId)).toMatchObject({ status: "cancelled", replies: [] });
    expect(await agentReplies(otherIssue!.id)).toEqual([]);
  }, 60_000);

  // A switch on either agent can forbid a mention. The question and its wait must stand all the same, and the person must
  // see the question. A refused mention stands there as the plain name; its link would let the named agent read the task.
  async function addAgent(name: string, interactions: Record<string, boolean> = {}) {
    const [agent] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "paused", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: { interactions } }).returning();
    return { id: agent!.id, link: `[@${name}](agent://${agent!.id})` };
  }
  const forbidMentions = () => db.update(agents).set({ permissions: { interactions: { canMentionAgents: false } } }).where(eq(agents.id, agentId));

  /** The run that gets the person's message: started by it, a Retry with the saved message, or the attempt after a failed turn. */
  const answering = {
    "its own wake": async (issueId: string) => (await wake(issueId, await write(issueId)))!.id,
    "a Retry": async (issueId: string) => pressRetry(issueId, (await savedMessage(issueId)).failedRunId),
    "a later attempt": async (issueId: string) => {
      failures = ["error"];
      await wake(issueId, await write(issueId));
      await quiet();
      return (await latestRun(issueId)).id;
    },
  };
  /** The wait stands: the decision is applied, and nothing goes on without the person. */
  async function expectWait(issueId: string, runId: string, by: string, replies: string[]) {
    await quiet();
    await heartbeat.reconcileStrandedAssignedIssues();
    await quiet();
    expect(await outcome(runId)).toEqual({ ...(by === "its own wake" ? shown : answered), replies });
    expect((await latestRun(issueId)).id).toBe(runId);
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "in_progress", assigneeAgentId: agentId });
  }

  /** The task's page shows the comment in place of the run's final message. It pairs the two by this record. */
  async function expectOnPage(runId: string) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, runId));
    expect(run!.resultJson?.presentationDecision).toMatchObject({ commentId: comment!.id, sourceEventId: expect.any(String) });
  }

  it.each(Object.entries(answering).flatMap(([by, start]) => (["the asking agent may mention nobody", "the named agent takes no mentions"] as const)
    .map(refusal => ({ by, start, refusal }))))(
    "keeps the question and its wait when it names a refused agent ($by, $refusal)", async ({ by, start, refusal }) => {
      const issueId = await task();
      const other = await addAgent("Other", refusal.startsWith("the named") ? { canReceiveMentionsFromAgents: false } : {});
      if (refusal.startsWith("the asking")) await forbidMentions();
      final = `The log ends before the mail. Ask ${other.link}?`;
      summary = `Shall I send it again, or shall ${other.link} do it?`;
      const runId = await start(issueId);
      await expectWait(issueId, runId, by, ["The log ends before the mail. Ask @Other?\n\nShall I send it again, or shall @Other do it?"]);
      await expectOnPage(runId);
    }, 60_000);

  it.each(Object.entries(inTheWay).flatMap(([what, { decision, hold }]) => ["live", "recovery"].map(path => ({ what, decision, hold, path }))))(
    "shows a question that names a refused agent when $what is in the way ($path)", async ({ decision, hold, path }) => {
      const issueId = await task();
      await hold(issueId);
      const other = await addAgent("Other", { canReceiveMentionsFromAgents: false });
      final = `The log ends before the mail. Ask ${other.link}?`;
      summary = `Shall I send it again, or shall ${other.link} do it?`;
      const run = await wake(issueId, await write(issueId));
      await quiet();
      if (path === "recovery") {
        // The server stopped right after the decision: nothing of this run is on the task yet.
        await db.delete(issueComments).where(eq(issueComments.createdByRunId, run!.id));
        await recoverPresentation(issueId, run!.id);
      }
      expect(await outcome(run!.id)).toEqual({ status: "succeeded", phase: "committed", decision,
        replies: ["The log ends before the mail. Ask @Other?\n\nShall I send it again, or shall @Other do it?"] });
      await expectOnPage(run!.id);
    }, 60_000);

  it.each(Object.entries(answering).map(([by, start]) => ({ by, start })))(
    "keeps the link of an allowed agent beside a refused one ($by)", async ({ by, start }) => {
      const issueId = await task();
      const allowed = await addAgent("Ada");
      const refused = await addAgent("Other", { canReceiveMentionsFromAgents: false });
      const ask = (ada: string, other: string) => `Shall ${ada}, ${other} or ${ada} send it? I asked ${other} before.`;
      final = summary = ask(allowed.link, refused.link);
      await expectWait(issueId, await start(issueId), by, [ask(allowed.link, "@Other")]);
    }, 60_000);

  it.each(Object.entries(answering).map(([by, start]) => ({ by, start })))(
    "does not repeat a question that the agent posted itself with the plain name ($by)", async ({ by, start }) => {
      const issueId = await task();
      const other = await addAgent("Other", { canReceiveMentionsFromAgents: false });
      beforeReport = async runId => {
        if (failed.has(runId)) return;
        await expect(issueService(db).addComment(issueId, `Shall ${other.link} send it?`, { agentId, runId })).rejects.toMatchObject({ status: 403 });
        await issueService(db).addComment(issueId, "Shall @Other send it?", { agentId, runId });
      };
      final = summary = `Shall ${other.link} send it?`;
      await expectWait(issueId, await start(issueId), by, ["Shall @Other send it?"]);
    }, 60_000);
});
