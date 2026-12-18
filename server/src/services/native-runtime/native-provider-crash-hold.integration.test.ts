/**
 * A first native_provider_process_crashed ends its run and leaves the saved provider session alone ("the next run on the
 * session resumes it", native-session-executor.ts). The executor's hold projection treated every terminal_failure as
 * exhausted: the task became Blocked, and the hold and its owner became the board's, so a first crash was a person's
 * card. Here the hold stays the system's, the task is not blocked, and the system's own pass continues the task; the
 * board gets it only through the same hand-off as any system-held native terminal hold (a definitive refusal, or once
 * it is older than NATIVE_TERMINAL_HOLD_HANDOFF_MS).
 */
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()), executeNativeSession: provider.execute,
}));
import { NativeProviderProcessCrashedError, NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { attentionService } from "../attention.js";
import { heartbeatService } from "../heartbeat.js";
import { deliverReconciledExecutions, handOffAgedNativeTerminalHolds, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { createReleaseIssueExecution } from "../../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";

describe("a first native provider process crash", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("native-provider-crash-hold-"); db = createDb(temporary.connectionString); });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** One agent with a task in progress and a native run that crashes at provider start. */
  async function crashedRun(failure: Error = new NativeProviderProcessCrashedError("the provider process was killed by SIGKILL", null),
    options: { beforeRun?: (f: { companyId: string; issueId: string }) => Promise<void> | void; pi?: boolean;
      /** A later run of the same task, on the given saved session (the task's earlier crash is `retryOfRunId`). */
      on?: { companyId: string; agentId: string; issueId: string; boardUserId: string; sessionId: string; retryOfRunId: string };
      /** More of the crashed run's own context (a person's Retry). */
      context?: Record<string, unknown> } = { pi: true }) {
    const companyId = options.on?.companyId ?? randomUUID(), agentId = options.on?.agentId ?? randomUUID(),
      issueId = options.on?.issueId ?? randomUUID(), runId = randomUUID(), boardUserId = options.on?.boardUserId ?? `board-${companyId}`;
    if (!options.on) {
      await db.insert(companies).values({ id: companyId, name: "Crash hold", issuePrefix: `C${companyId.slice(0, 6).toUpperCase().replace(/-/g, "")}` });
      await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner", permissions: {},
        adapterConfig: { provider: "opencode", model: "test-model" } });
      await db.insert(authUsers).values({ id: boardUserId, name: "Board", email: `${boardUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: boardUserId, status: "active", membershipRole: "owner" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Reconcile the ledger", status: "in_progress", workMode: "standard",
        assigneeAgentId: agentId, createdByUserId: boardUserId, responsibleUserId: boardUserId });
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, responsibleUserId: boardUserId,
      contextSnapshot: { issueId, ...options.context,
        ...(options.on ? { previousRunId: options.on.retryOfRunId, retryOfRunId: options.on.retryOfRunId } : {}) },
      ...(options.on ? { nativeSessionId: options.on.sessionId, retryOfRunId: options.on.retryOfRunId } : {}) });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [run] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId)).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: options.pi ? { kind: "pi_rpc", model: "test/model" } as never : { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Continue the task using its history.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: options.pi ? "pi_rpc" : "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution,
      ...(options.pi ? { sessionCheckpoint: { identity: { runId, sessionId: native.normalizedSessionId } } } : {}) },
      ...(options.pi ? { driverKind: "pi_rpc", nativeSessionId: native.normalizedSessionId } : {}) }).where(eq(heartbeatRuns.id, runId));
    // A Pi run's saved task session, as the run's own write leaves it: it names this run and this session.
    if (options.pi && options.on) await db.update(agentTaskSessions).set({ lastRunId: runId }).where(and(
      eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, issueId)));
    else if (options.pi) await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: native.normalizedSessionId }, sessionDisplayId: native.normalizedSessionId, lastRunId: runId });
    await options.beforeRun?.({ companyId, issueId });
    provider.execute.mockReset().mockRejectedValue(failure);
    const unexpected = async () => { throw new Error("Unexpected provider call"); };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend: { descriptor: unexpected, openSession: unexpected } })
      .catch(() => undefined);
    return { companyId, agentId, issueId, runId, boardUserId };
  }
  /** The failed run's release of its task, as the heartbeat runs it after the failure (the wake queue's own release). */
  async function release(f: { companyId: string; runId: string }) {
    const releaseQueue = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => null,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup: async () => null }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} } as never,
    });
    return releaseQueue({ companyId: f.companyId, runId: f.runId, now: new Date() });
  }
  const holdOf = async (issueId: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0];
  async function boardCards(f: { companyId: string; issueId: string; boardUserId: string }) {
    const found: string[] = [];
    for (const view of ["mine", "company", "unassigned", "all"] as const) {
      const feed = await attentionService(db).list(f.companyId, { userId: f.boardUserId, view });
      // A task's own card, or a recovery card on its hold.
      for (const item of feed.items) if (item.subject.id === f.issueId
        || (item.subject.metadata as { sourceIssueId?: unknown } | undefined)?.sourceIssueId === f.issueId) found.push(`${view}:${item.dedupKey}`);
    }
    return found;
  }

  it("leaves the task unblocked and its hold with the system, so nothing is a person's card", async () => {
    const f = await crashedRun();
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_process_crashed" });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).not.toBe("blocked");
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "system", status: "active", cause: "native_provider_process_crashed" });
    expect(await boardCards(f)).toEqual([]);
  }, 120_000);

  it("is continued by the system's own pass: the hold is settled to a continuation and the task gets its next run", async () => {
    const f = await crashedRun();
    await settleUnrecoverableExecutions(db, new Date());
    const hold = await holdOf(f.issueId);
    expect(hold, "the pass settled the hold into a continuation, not into a card").toMatchObject({ status: "resolved", ownerType: "system", outcome: "restored" });
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId)));
    expect(next.filter(run => run.id !== f.runId), "a next run exists for the task").not.toEqual([]);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).not.toBe("blocked");
  }, 120_000);

  it("continues a Pi run's first crash on the SAME saved session: the system holds it, nothing blocks the task", async () => {
    // A resume that got no answer inside the start bound fails the run with this code, held as a watchdog hold.
    const f = await crashedRun();
    const [crashed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await release(f);
    const held = await holdOf(f.issueId);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const cardsAfterRelease = await boardCards(f);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const next = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
      .filter(run => run.id !== f.runId);
    const snapshot = next[0]?.contextSnapshot as Record<string, unknown> | undefined;
    expect({
      hold: { kind: held?.kind, cause: held?.cause, ownerType: held?.ownerType },
      taskAfterRelease: task!.status,
      cardsAfterRelease,
      continuations: next.length,
      sessionContinued: next[0]?.sessionIdBefore ?? null,
      freshSession: snapshot?.forceFreshSession === true,
      keptSession: ((await holdOf(f.issueId))?.evidence.freshContinuation as { session?: unknown } | undefined)?.session === "kept",
    }).toEqual({
      hold: { kind: "active_run_watchdog", cause: "native_provider_process_crashed", ownerType: "system" },
      taskAfterRelease: "in_progress",
      cardsAfterRelease: [],
      continuations: 1,
      // Session before the crash = session the continuation runs on.
      sessionContinued: crashed!.nativeSessionId,
      freshSession: false,
      keptSession: true,
    });
  }, 120_000);

  const blockedRows = (issueId: string) => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
    eq(activityLog.action, "issue.updated"), sql`${activityLog.details}->>'status' = 'blocked'`));

  it("leaves a driver whose session this continuation cannot keep with the board, blocked with its activity row (guard)", async () => {
    const f = await crashedRun(undefined, { pi: false });
    await release(f);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "board", status: "active" });
    expect((await blockedRows(f.issueId)).map(row => row.details)).toEqual([expect.objectContaining({
      status: "blocked", previousStatus: "in_progress", reason: "native_provider_process_crashed", unblockOwner: "board" })]);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const next = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
      .filter(run => run.id !== f.runId);
    expect(next, "the system continues nothing the board holds").toEqual([]);
  }, 120_000);

  it("keeps a Pi run's other terminal failure with the board, blocked with its activity row (guard)", async () => {
    const f = await crashedRun(new NativeProviderTerminalFailure("provider_failed", false), { pi: true });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "board", status: "active" });
    expect(await blockedRows(f.issueId)).toHaveLength(1);
  }, 120_000);

  it("hands a crash hold the system has not continued to the board once it is older than the hand-off bound", async () => {
    const f = await crashedRun();
    await handOffAgedNativeTerminalHolds(db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1_000));
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "board", status: "active", cause: "native_provider_process_crashed" });
    expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).toHaveLength(1);
    expect(await boardCards(f), "the handed-off hold is a person's card").not.toEqual([]);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const next = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
      .filter(run => run.id !== f.runId);
    expect(next, "the system continues nothing it handed to the board").toEqual([]);
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "board", status: "active" });
  }, 120_000);

  it("gives the board a crash that repeats on the same session after the system's one continuation", async () => {
    const f = await crashedRun();
    await release(f);
    await settleUnrecoverableExecutions(db, new Date());
    expect(await holdOf(f.issueId), "the first crash was settled into the system's continuation").toMatchObject({ status: "resolved", ownerType: "system" });
    const [first] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const again = await crashedRun(undefined, { pi: true, on: { ...f, sessionId: first!.nativeSessionId!, retryOfRunId: f.runId } });
    await release(again);
    const [repeat] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${again.runId}`));
    const [second] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, again.runId));
    expect({
      sameSession: second!.nativeSessionId === first!.nativeSessionId,
      hold: { cause: repeat?.cause, ownerType: repeat?.ownerType, status: repeat?.status },
      task: (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status,
      blockedRows: (await blockedRows(f.issueId)).filter(row => row.runId === again.runId).length,
    }).toEqual({
      sameSession: true,
      hold: { cause: "native_provider_process_crashed", ownerType: "board", status: "active" },
      task: "blocked",
      blockedRows: 1,
    });
    await settleUnrecoverableExecutions(db, new Date());
    const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, repeat!.id));
    expect(after, "the system's pass leaves the repeat with the board").toMatchObject({ ownerType: "board", status: "active" });
  }, 120_000);

  /** A person's message on the task and its wake, as the comment route makes them. */
  async function say(f: { companyId: string; agentId: string; issueId: string; boardUserId: string }, body: string, reset = false) {
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.boardUserId, body } as typeof issueComments.$inferInsert).returning();
    await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: f.boardUserId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment!.id, wakeCommentId: comment!.id,
        source: "issue.comment", wakeReason: "issue_commented", ...(reset ? { forceFreshSession: true } : {}) } });
    return comment!;
  }
  /** The task's runs after the crash, each with whether it starts a new conversation or resumes the crashed run's. */
  async function nextRuns(f: { companyId: string; agentId: string; runId: string }, crashedSession: string | null) {
    return (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
      .filter(run => run.id !== f.runId)
      .map(run => ({ fresh: (run.contextSnapshot as Record<string, unknown> | null)?.forceFreshSession === true,
        sameSession: run.sessionIdBefore === crashedSession }));
  }
  const personWakes = (f: { companyId: string; issueId: string }) => db.select({ status: agentWakeupRequests.status })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));

  it("gives the board the crash of a person's Retry that already kept the session, never a fresh session", async () => {
    const f = await crashedRun(undefined, { pi: true, context: { taskRetryRequestId: randomUUID() } });
    const [crashed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await release(f);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    expect({ hold: { ownerType: (await holdOf(f.issueId))?.ownerType, status: (await holdOf(f.issueId))?.status },
      runs: await nextRuns(f, crashed!.nativeSessionId) }).toEqual({ hold: { ownerType: "board", status: "active" }, runs: [] });
  }, 120_000);

  it("gives the board a crash whose run left a person's message waiting, never a fresh session", async () => {
    // The message arrives while the crashing run still holds the task, so it waits as saved input.
    let message: { id: string } | undefined;
    const f = await crashedRun(undefined, { pi: true, beforeRun: async g => {
      const [task] = await db.select().from(issues).where(eq(issues.id, g.issueId));
      message = await say({ ...g, agentId: task!.assigneeAgentId!, boardUserId: task!.createdByUserId! }, "Please also check March.");
    } });
    const [crashed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await release(f);
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    expect(message, "the person's message was saved").toBeDefined();
    expect({ hold: { ownerType: (await holdOf(f.issueId))?.ownerType, status: (await holdOf(f.issueId))?.status },
      runs: await nextRuns(f, crashed!.nativeSessionId), personWakes: (await personWakes(f)).map(wake => wake.status) })
      .toEqual({ hold: { ownerType: "board", status: "active" }, runs: [], personWakes: ["deferred_issue_execution"] });
  }, 120_000);

  it.each([{ reset: false, outcome: "continues on the SAME session" }, { reset: true, outcome: "keeps the person's own reset to a new session" }])(
    "a person's message after the system's pass joins its continuation, which $outcome", async ({ reset }) => {
      const f = await crashedRun();
      const [crashed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      await release(f);
      await settleUnrecoverableExecutions(db, new Date());
      await say(f, reset ? "/new Start over from the summary." : "Please also check March.", reset);
      await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
      expect({ kept: ((await holdOf(f.issueId))?.evidence.freshContinuation as { session?: unknown } | undefined)?.session ?? null,
        runs: await nextRuns(f, crashed!.nativeSessionId) })
        .toEqual({ kept: "kept", runs: [{ fresh: reset, sameSession: true }] });
    }, 120_000);

  it("keeps a person-owned stop of the same shape with the board (guard)", async () => {
    const f = await crashedRun();
    await db.update(issueRecoveryActions).set({ cause: "native_provider_side_effect_pending", ownerType: "board" })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    await handOffAgedNativeTerminalHolds(db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1_000));
    expect(await holdOf(f.issueId)).toMatchObject({ ownerType: "board", cause: "native_provider_side_effect_pending" });
  }, 120_000);

  describe("the activity of a failure that blocks the task", () => {
    const blockingFailure = () => new NativeProviderTerminalFailure("provider_failed", false);
    const rows = (issueId: string) => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")));

    function watch() {
      const seen: Array<{ action: string; entityId: string }> = [];
      let off = () => {};
      return { seen, beforeRun: ({ companyId }: { companyId: string }) => {
        off = subscribeCompanyLiveEvents(companyId, event => {
          if (event.type === "activity.logged") seen.push({ action: (event.payload as { action: string }).action, entityId: (event.payload as { entityId: string }).entityId });
        });
      }, stop: () => off() };
    }

    it("saves the issue.updated row with the unblock owner and publishes it once, after the commit", async () => {
      const watcher = watch();
      try {
        const f = await crashedRun(blockingFailure(), { beforeRun: watcher.beforeRun });
        expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
        const saved = await rows(f.issueId);
        expect(saved).toHaveLength(1);
        expect(saved[0]!.details).toMatchObject({ status: "blocked", previousStatus: "in_progress", unblockOwner: "board" });
        expect(watcher.seen.filter(event => event.action === "issue.updated" && event.entityId === f.issueId)).toHaveLength(1);
      } finally { watcher.stop(); }
    }, 120_000);

    it("saves and publishes nothing when the failure's transaction rolls back", async () => {
      const watcher = watch();
      const guard = `refuse_hold_${randomUUID().replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${guard}() returns trigger language plpgsql as $$ begin raise exception 'hold write refused'; end $$`));
      try {
        await db.execute(sql.raw(`create trigger ${guard} before insert on issue_recovery_actions for each row execute function ${guard}()`));
        const f = await crashedRun(blockingFailure(), { beforeRun: watcher.beforeRun });
        expect(await rows(f.issueId)).toEqual([]);
        expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).not.toBe("blocked");
        expect(watcher.seen.filter(event => event.action === "issue.updated" && event.entityId === f.issueId)).toEqual([]);
      } finally {
        watcher.stop();
        await db.execute(sql.raw(`drop trigger if exists ${guard} on issue_recovery_actions`));
        await db.execute(sql.raw(`drop function if exists ${guard}()`));
      }
    }, 120_000);
  });
});
