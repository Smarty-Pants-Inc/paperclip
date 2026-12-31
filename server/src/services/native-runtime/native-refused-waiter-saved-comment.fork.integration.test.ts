import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, controllerInstances, createDb,
  environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A blocked task's refused waiter, past its bound, with a person's message saved behind it. The board then moves the
// task blocked -> in_review with the same assignee: the board's update makes no wake for that move (routes/issues.ts,
// only backlog, blocked -> todo, closed -> todo and review -> todo wake the assignee). Does the message get a run?
describe("a person's message saved behind a blocked task's refused waiter", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-refused-waiter-saved-comment-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const hours = (n: number) => n * 3_600_000;
  const nativeSessionId = randomUUID();
  // A rebindable source: a resume rebinds only a checkpoint that names its session (native-session-resume.ts).
  const checkpoint = { sessionId: "kept-provider-session", providerSessionId: "kept-provider-session",
    providerIdentity: { kind: "codex", id: "kept-provider-session" } };

  async function goneBoot(stoppedHoursAgo: number) {
    const bootId = randomUUID();
    const at = new Date(Date.now() - hours(stoppedHoursAgo));
    await db.insert(controllerInstances).values({ bootId, processSpace: `space-${bootId}`, pid: 4242, startedAt: at,
      renewedAt: at, leaseExpiresAt: at, stoppedAt: at });
    return bootId;
  }

  // The waiter, its REAL predecessor (the warm owner it waits on: the task's previous native run, succeeded, on the same
  // session) and the task's session pointer naming that predecessor.
  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    const rowBoot = await goneBoot(28), ownerBoot = await goneBoot(28);
    await db.insert(companies).values({ id: companyId, name: "Saved comment waiter", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Task agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST saved comment", responsibleUserId: "test-board",
      status: "blocked", assigneeAgentId: agentId });
    const ownerAt = new Date(Date.now() - hours(29));
    await db.insert(heartbeatRuns).values({ id: ownerRunId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, issueId, nativeSessionId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "assignment",
      startedAt: ownerAt, createdAt: ownerAt, finishedAt: new Date(ownerAt.getTime() + 60_000),
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { ...checkpoint, identity: { companyId, issueId, agentId, sessionId: nativeSessionId, runId: ownerRunId } } } });
    await db.insert(nativeRunFinalizations).values({ runId: ownerRunId, companyId, issueId, phase: "committed" });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: nativeSessionId }, sessionDisplayId: nativeSessionId, lastRunId: ownerRunId });
    const startedAt = new Date(Date.now() - hours(28));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, nativeSessionId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      startedAt, createdAt: startedAt,
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const since = startedAt.toISOString();
    const shutdownAt = new Date(startedAt.getTime() + 60_000);
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS), failureCode: NATIVE_RETAINED_OWNER_WAIT,
      recoveryState: "awaiting_runner_reattach", leaseOwner: null, leaseExpiresAt: shutdownAt, controllerBootId: rowBoot,
      recoveryHistory: [{ at: shutdownAt.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM",
        processPid: null, processStartedAt: null }],
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        message: "Waiting for the retained native controller owner to release its lease.",
        providerSessionEstablished: false, providerEventsExist: false,
        waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBoot, since } } });
    return { companyId, agentId, issueId, runId, ownerRunId };
  }

  const recheck = (runId: string, now = new Date()) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });

  it("gets a run after the board moves the task blocked -> in_review", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const [comment] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user",
      authorUserId: "test-board", body: "TEST: please continue with the next step" }).returning();
    await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: "test-board",
      payload: { issueId: seeded.issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId: seeded.issueId, wakeCommentId: comment.id, source: "issue.comment" } })
      .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
    const saved = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`)))[0]!;
    const waiting = await saved();
    expect(waiting, "the message's wake").toMatchObject({ status: "deferred_issue_execution", runId: null });

    // The live-recovery re-check of the waiter, past its bound, while the task is blocked.
    await recheck(seeded.runId);
    const [afterBound] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));

    // The board moves the task blocked -> in_review, same assignee: no wake from the board's update.
    await db.update(issues).set({ status: "in_review", updatedAt: new Date() }).where(eq(issues.id, seeded.issueId));

    // What runs next: the saved receipt's worker, the stranded-work sweep, and the waiter's own re-armed re-check.
    await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId, requestId: waiting.id });
    await service.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });
    const admitted = (await recheck(seeded.runId, new Date(Date.now() + 31_000))).map(claim => claim.runId);
    await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId, requestId: waiting.id });

    const [waiter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, seeded.runId));
    const others = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    const carrying = others.filter(run => {
      const context = run.contextSnapshot as Record<string, unknown> | null;
      return [context?.wakeCommentId, ...((context?.wakeCommentIds as unknown[] | undefined) ?? [])].includes(comment.id);
    });
    const wake = await saved();
    const facts = { afterBound: afterBound.status, waiter: waiter.status, phase: coordinator.phase, admitted: admitted.includes(seeded.runId),
      wake: wake.status, wakeRunId: wake.runId, otherRuns: others.map(run => `${run.status}:${run.invocationSource}`), carrying: carrying.length };
    // Delivered exactly once: one run carries the message, and the message's saved receipt is that run's.
    expect({ carrying: carrying.length, admitted: admitted.includes(seeded.runId), wakeRunId: wake.runId }, JSON.stringify(facts))
      .toEqual({ carrying: 1, admitted: false, wakeRunId: carrying[0]?.id });
    await service.drainActiveRunExecutions?.();
  }, 90_000);

  // The end hands on what waited behind the waiter, as an obsolete stall notification's end does: the saved receipt's
  // worker (which the end hints) gives the message its own run at once, with the task still blocked, and that run
  // resumes the task's kept session from its real predecessor. The task keeps its status and gets no recovery hold.
  it("gets its own run at once after the end, resuming the task's kept session", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const { findNativeSessionResumeRun } = await import("./native-session-resume.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const [comment] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user",
      authorUserId: "test-board", body: "TEST: please continue with the next step" }).returning();
    await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: "test-board",
      payload: { issueId: seeded.issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId: seeded.issueId, wakeCommentId: comment.id, source: "issue.comment" } })
      .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
    const [waiting] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`));
    expect(waiting, "the message's wake").toMatchObject({ status: "deferred_issue_execution", runId: null });

    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)))[0]!.status).toBe("failed");
    await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId, requestId: waiting.id });

    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    expect(next, "the message's own run").toHaveLength(1);
    const context = next[0]!.contextSnapshot as Record<string, unknown> | null;
    expect([context?.wakeCommentId, ...((context?.wakeCommentIds as unknown[] | undefined) ?? [])]).toContain(comment.id);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
    expect(wake!.runId, "the saved receipt is the run's").toBe(next[0]!.id);
    // The task is left as it was: still blocked, no recovery hold, the session pointer on the predecessor.
    const [task] = await db.select().from(issues).where(eq(issues.id, seeded.issueId));
    expect(task!.status).toBe("blocked");
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, seeded.issueId))).toEqual([]);
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, seeded.issueId));
    expect(pointer).toMatchObject({ lastRunId: seeded.ownerRunId, sessionParamsJson: { sessionId: nativeSessionId } });
    // Same-session delivery: the run's resume selection (heartbeat/runtime-selection.ts) takes the task's session from
    // the kept checkpoint (the ended waiter's inherited copy of its predecessor's), never a fresh one.
    const source = await findNativeSessionResumeRun(db, { companyId: seeded.companyId, agentId: seeded.agentId,
      issueId: seeded.issueId, normalizedSessionId: nativeSessionId, currentRunId: next[0]!.id, beforeCreatedAt: next[0]!.createdAt });
    expect(source, "the run's resume source").not.toBeNull();
    expect({ fromThisTask: ([seeded.runId, seeded.ownerRunId] as string[]).includes(source!.id), nativeSessionId: source!.nativeSessionId,
      providerSessionId: (source!.runnerProfileJson as Record<string, any>)?.sessionCheckpoint?.providerSessionId })
      .toEqual({ fromThisTask: true, nativeSessionId, providerSessionId: checkpoint.providerSessionId });
    await service.drainActiveRunExecutions?.();
  }, 90_000);

  // The person writes into an OLDER block, so the hand-back may take the task's next turn. The board then resolves the
  // task's recovery action as blocked WITHOUT changing its status (routes/issues.ts records issue.recovery_action_resolved,
  // not another issue.updated). That newer board outcome must hold the messages: drains start no run and keep them
  // saved. A later move to in_review gives them exactly one run.
  it("keeps the handed-back messages saved when the board resolves the task's recovery as blocked", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    // The board's block, OLDER than the messages.
    await db.insert(activityLog).values({ companyId: seeded.companyId, actorType: "user", actorId: "test-board", action: "issue.updated",
      entityType: "issue", entityId: seeded.issueId, details: { status: "blocked" }, createdAt: new Date(Date.now() - hours(30)) });
    const [first, second] = await db.insert(issueComments).values([
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: please continue with the next step", createdAt: new Date(Date.now() - hours(28) - 2_000) },
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: and then report back", createdAt: new Date(Date.now() - hours(28) - 1_000) },
    ]).returning();
    const ids = [first!.id, second!.id];
    const context = { issueId: seeded.issueId, source: "issue.comment", wakeReason: "issue_commented",
      wakeCommentId: second!.id, commentId: second!.id, wakeCommentIds: ids };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    const [own] = await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: "test-board", requestedAt: first!.createdAt,
      claimedAt: run!.startedAt, runId: seeded.runId,
      payload: { issueId: seeded.issueId, commentId: second!.id, mutation: "comment", _paperclipWakeContext: context } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: own!.id, contextSnapshot: context }).where(eq(heartbeatRuns.id, seeded.runId));

    // The live-recovery re-check of the waiter, past its bound, while the task is blocked: the waiter ends.
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)))[0]!.status).toBe("failed");

    // The board resolves the task's recovery action as blocked; the task's status stays blocked.
    const resolvedAt = new Date();
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: seeded.companyId, sourceIssueId: seeded.issueId,
      ownerType: "board", kind: "active_run_watchdog", cause: "native_retained_owner_wait", fingerprint: `wait-${seeded.runId}`,
      nextAction: "Decide on the stalled run.", evidence: { runId: seeded.runId }, status: "resolved", outcome: "blocked",
      resolvedAt, updatedAt: resolvedAt }).returning();
    await db.insert(activityLog).values({ companyId: seeded.companyId, actorType: "user", actorId: "test-board",
      action: "issue.recovery_action_resolved", entityType: "issue", entityId: seeded.issueId,
      details: { actionId: action!.id, outcome: "blocked" }, createdAt: resolvedAt });

    const others = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    const saved = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).filter(wake => ids.some(id => JSON.stringify(wake.payload).includes(id)));
    const savedIds = (wake: typeof agentWakeupRequests.$inferSelect) =>
      ((wake.payload as Record<string, any>)?._paperclipWakeContext?.wakeCommentIds ?? []) as string[];
    const drain = async (at: number) => {
      for (let pass = 0; pass < 3; pass++) {
        await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId });
        await service.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });
        expect(await recheck(seeded.runId, new Date(Date.now() + at + 31_000 * (pass + 1)))).toEqual([]);
      }
    };

    // Drains under the board's newer blocked outcome: no run, and the messages stay saved in order.
    await drain(0);
    expect({ runs: (await others()).map(row => `${row.status}:${row.invocationSource}`), saved: (await saved()).map(savedIds) })
      .toEqual({ runs: [], saved: [ids] });

    // The board then moves the task blocked -> in_review: the messages get exactly one run, in order.
    await db.update(issues).set({ status: "in_review", updatedAt: new Date() }).where(eq(issues.id, seeded.issueId));
    await drain(120_000);
    const carried = (row: typeof heartbeatRuns.$inferSelect) => {
      const snapshot = row.contextSnapshot as Record<string, unknown> | null;
      return [...new Set([...((snapshot?.wakeCommentIds as string[] | undefined) ?? []), snapshot?.wakeCommentId])]
        .filter((id): id is string => typeof id === "string");
    };
    const after = await others();
    const carrying = after.filter(row => ids.some(id => carried(row).includes(id)));
    expect({ carrying: carrying.length, messages: carrying[0] ? carried(carrying[0]).filter(id => ids.includes(id)) : [],
      pending: (await saved()).length }, JSON.stringify(after.map(row => `${row.status}:${carried(row).join(",")}`)))
      .toEqual({ carrying: 1, messages: ids, pending: 0 });
    await service.drainActiveRunExecutions?.();
  }, 90_000);

  // The person's messages are the waiter's OWN claimed wake (it started the warm follow-up) and a second message merged
  // into the same run, queued in the person's order B, A. The board blocked the task after they wrote them. The end
  // settles that claim; the messages must not end with it, and must not start a run against the newer block. Drains
  // before the board's release give no run and keep the messages saved; after blocked -> in_review, repeated drains give
  // them exactly one run, in the person's order.
  it("keeps the waiter's own claimed messages saved across a newer block, then delivers them once in order", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const [first, second] = await db.insert(issueComments).values([
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: please continue with the next step", createdAt: new Date(Date.now() - hours(28) - 2_000) },
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: and then report back", createdAt: new Date(Date.now() - hours(28) - 1_000) },
    ]).returning();
    // The person's queued order: B before A.
    const ids = [second!.id, first!.id];
    const context = { issueId: seeded.issueId, source: "issue.comment", wakeReason: "issue_commented",
      wakeCommentId: first!.id, commentId: first!.id, wakeCommentIds: ids };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    const [own] = await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: "test-board", requestedAt: first!.createdAt,
      claimedAt: run!.startedAt, runId: seeded.runId,
      payload: { issueId: seeded.issueId, commentId: first!.id, mutation: "comment", _paperclipWakeContext: context } }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "coalesced",
      requestedByActorType: "user", requestedByActorId: "test-board", requestedAt: second!.createdAt, runId: seeded.runId,
      payload: { issueId: seeded.issueId, commentId: second!.id, mutation: "comment", coalescedIntoWakeupRequestId: own!.id,
        _paperclipWakeContext: { ...context, wakeCommentIds: [second!.id] } } });
    await db.update(heartbeatRuns).set({ wakeupRequestId: own!.id, contextSnapshot: context }).where(eq(heartbeatRuns.id, seeded.runId));
    // The board's block, newer than the messages.
    await db.insert(activityLog).values({ companyId: seeded.companyId, actorType: "user", actorId: "test-board", action: "issue.updated",
      entityType: "issue", entityId: seeded.issueId, details: { status: "blocked" }, createdAt: new Date(Date.now() - hours(1)) });

    // The live-recovery re-check of the waiter, past its bound, while the task is blocked: the waiter ends.
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)))[0]!.status).toBe("failed");

    const others = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    const saved = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).filter(wake => ids.some(id => JSON.stringify(wake.payload).includes(id)));
    const savedIds = (wake: typeof agentWakeupRequests.$inferSelect) =>
      ((wake.payload as Record<string, any>)?._paperclipWakeContext?.wakeCommentIds ?? []) as string[];
    const drain = async (at: number) => {
      for (let pass = 0; pass < 3; pass++) {
        await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId });
        await service.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });
        expect(await recheck(seeded.runId, new Date(Date.now() + at + 31_000 * (pass + 1)))).toEqual([]);
      }
    };

    // Drains while the newer block is current: no run, and the messages stay saved in the person's order.
    await drain(0);
    const whileBlocked = { runs: (await others()).map(row => `${row.status}:${row.invocationSource}`),
      saved: (await saved()).map(savedIds) };
    expect(whileBlocked).toEqual({ runs: [], saved: [ids] });

    // The board moves the task blocked -> in_review, same assignee: no wake from the board's update.
    await db.update(issues).set({ status: "in_review", updatedAt: new Date() }).where(eq(issues.id, seeded.issueId));
    await drain(120_000);

    const carried = (row: typeof heartbeatRuns.$inferSelect) => {
      const snapshot = row.contextSnapshot as Record<string, unknown> | null;
      return [...new Set([...((snapshot?.wakeCommentIds as string[] | undefined) ?? []), snapshot?.wakeCommentId])]
        .filter((id): id is string => typeof id === "string");
    };
    const after = await others();
    const carrying = after.filter(row => ids.some(id => carried(row).includes(id)));
    const pending = await saved();
    const facts = { runs: after.map(row => `${row.status}:${row.invocationSource}:${carried(row).join(",")}`), pending: pending.length };
    expect({ carrying: carrying.length, messages: carrying[0] ? carried(carrying[0]).filter(id => ids.includes(id)) : [],
      pending: pending.length }, JSON.stringify(facts)).toEqual({ carrying: 1, messages: ids, pending: 0 });
    await service.drainActiveRunExecutions?.();
  }, 90_000);
});
