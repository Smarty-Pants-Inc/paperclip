import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companyMemberships, controllerInstances, createDb, heartbeatRuns, issueComments,
  issues, issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "../services/native-runtime/native-controller-recovery.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "../services/native-runtime/native-recovery-wait-codes.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

const support = await getRecoveryPostgresSupport({});

function gate() {
  let open!: () => void;
  const opened = new Promise<void>(resolve => { open = resolve; });
  return { open, opened };
}

// A person writes on a task. The agent answers and closes its turn with "yielded" (wait for the next reply). The answer
// is a comment on the task, whether the message started its run itself or waited first and was promoted later.
// Real server services and a real database; only the model provider is scripted.
describe.skipIf(!support.supported)("the answer to a promoted message shows on the task (fork)", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let companyId: string, agentId: string, userId: string;
  // What the scripted model does in the turn of each run.
  let onTurn: (runId: string) => Promise<void>;
  let beforeReport: (runId: string) => Promise<void>;
  let waitsFor: "response_wake" | "monitor";
  // The run the last promoted message waited behind.
  let holderRunId: string;

  const backend: () => NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = () => (execution, context) => {
    const runId = execution.binding.runId;
    const scripted = completingBackend(db, { finishesTask: true })(execution, context);
    const script = (session: Awaited<ReturnType<typeof scripted.openSession>>) => ({
      ...session,
      startTurn: async (...args: Parameters<typeof session.startTurn>) => {
        await onTurn(runId);
        return session.startTurn(...args);
      },
      result: async () => {
        await beforeReport(runId);
        const turn = (await session.result())!;
        return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: "yielded" as const },
          result: { ...turn.result, reportedWorkDisposition: "yielded" as const, summary: "Done.", evidence: [], verification: [],
            attentionRequests: [], continuation: { kind: waitsFor, summary: "Wait for a reply.",
              idempotencyKey: `reply-${runId}` } } };
      },
    });
    return {
      ...scripted,
      openSession: async input => script(await scripted.openSession(input)),
      recoverSession: async (snapshot, options) => {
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
    userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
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

  async function write(issueId: string) {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Is the report ready?" }).returning();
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

  const quiet = () => waitForCondition("the runs to settle", async () => heartbeat.getTaskDrainStatus().quiescent &&
    (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .every(run => run.status !== "queued" && run.status !== "running"), 30_000);

  /** What a person and the board see of one run. */
  async function outcome(runId: string) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const replies = await db.select({ body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.createdByRunId, runId)));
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
    holderRunId = holderId!;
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

  // The run that should answer only waits for a session owner on a server that is gone. It ends at its bound before any
  // provider turn, the server hands the message back, and the saved receipt's worker promotes it into a new run.
  it("shows the answer to a message that a refused waiter handed back", async () => {
    const issueId = await task();
    const goneBoot = async () => {
      const bootId = randomUUID(), at = new Date(Date.now() - 28 * 3_600_000);
      await db.insert(controllerInstances).values({ bootId, processSpace: `space-${bootId}`, pid: 4242, startedAt: at,
        renewedAt: at, leaseExpiresAt: at, stoppedAt: at });
      return bootId;
    };
    const rowBoot = await goneBoot(), ownerBoot = await goneBoot();
    const ownerRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const commentId = await write(issueId);
    const startedAt = new Date();
    const context = { issueId, taskKey: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId,
      wakeCommentId: commentId, wakeCommentIds: [commentId] };
    await db.insert(heartbeatRuns).values({ id: ownerRunId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, issueId, nativeSessionId: sessionId, scopeKind: "issue", contextSnapshot: { issueId },
      invocationSource: "assignment", startedAt, createdAt: new Date(startedAt.getTime() - 60_000), finishedAt: startedAt });
    await db.insert(nativeRunFinalizations).values({ runId: ownerRunId, companyId, issueId, phase: "committed" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, nativeSessionId: sessionId, scopeKind: "issue", contextSnapshot: context,
      invocationSource: "automation", startedAt, createdAt: startedAt,
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" } } });
    const [own] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "claimed", requestedByActorType: "user", requestedByActorId: userId, runId,
      claimedAt: startedAt, payload: { issueId, commentId, mutation: "comment", _paperclipWakeContext: context } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: own!.id }).where(eq(heartbeatRuns.id, runId));
    // The waiter ends at its bound on a blocked task, as a stall notification's waiter does.
    await db.update(issues).set({ status: "blocked", executionRunId: runId, executionLockedAt: startedAt })
      .where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS), failureCode: NATIVE_RETAINED_OWNER_WAIT,
      recoveryState: "awaiting_runner_reattach", leaseExpiresAt: startedAt, controllerBootId: rowBoot,
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        message: "Waiting for the retained native controller owner to release its lease.", providerSessionEstablished: false,
        providerEventsExist: false, waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBoot, since: startedAt.toISOString() } } });

    await claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false,
      now: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000) });
    const [waiter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(waiter!.status).toBe("failed");
    // The board unblocks the task. No worker ran in between, so the saved message gets its run only now.
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await quiet();

    const next = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)))
      .filter(run => run.id !== runId && run.id !== ownerRunId);
    expect(next, "the message's own run").toHaveLength(1);
    expect(await wakeOf(next[0]!.id)).toMatchObject({ source: "issue", reason: "issue_execution_promoted",
      requestedByActorType: "user", payload: { handedBackInput: { sourceRunId: runId } } });
    expect(await outcome(next[0]!.id)).toEqual(shown);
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
    // The run the message waited behind leaves its own closing line. That one does not answer the message.
    expect(replies.filter(reply => reply.runId !== holderRunId)).toEqual([{ runId }]);
  }, 60_000);
});
