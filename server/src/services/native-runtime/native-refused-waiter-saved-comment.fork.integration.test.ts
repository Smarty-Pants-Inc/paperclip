import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, controllerInstances, createDb,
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
  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };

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
    // Delivered: a run carries the message, or the message still waits behind the waiter that the re-check admitted
    // (its turn resumes, and the saved message follows it as on any run's end).
    const delivered = carrying.length > 0 || (admitted.includes(seeded.runId) && wake.status === "deferred_issue_execution");
    expect({ delivered }, JSON.stringify(facts)).toEqual({ delivered: true });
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
});
