import { createHash, randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, controllerInstances, createDb,
  environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { readRunCancellation, requestedRunCancellation } from "../run-cancellation.js";

// A run waiting on a warm owner (native_controller_recovery_waiting_for_owner) whose controller boot is gone: the boot
// that held the waiter's own row shut down gracefully (its recovery state is awaiting_runner_reattach) and the boot
// the wait names is gone too. The wait is far past its bound (600 s).
describe("a waiter whose owner's boot is gone, past the bound", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-gone-owner-waiter-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };
  const hours = (n: number) => n * 3_600_000;

  async function goneBoot(stoppedHoursAgo: number) {
    const bootId = randomUUID();
    const at = new Date(Date.now() - hours(stoppedHoursAgo));
    await db.insert(controllerInstances).values({ bootId, processSpace: `space-${bootId}`, pid: 4242, startedAt: at,
      renewedAt: at, leaseExpiresAt: at, stoppedAt: at });
    return bootId;
  }

  async function waiter(input: { status: string; namesOwner?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    const rowBoot = await goneBoot(28), ownerBoot = await goneBoot(28);
    await db.insert(companies).values({ id: companyId, name: "Gone owner waiter", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: input.status, assigneeAgentId: agentId });
    const startedAt = new Date(Date.now() - hours(28));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      startedAt, createdAt: startedAt,
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const since = startedAt.toISOString();
    const shutdownAt = new Date(startedAt.getTime() + 60_000);
    // As the executor's owner wait writes it, then the graceful shutdown of the row's own boot (heartbeat/recovery.ts
    // suspendNativeRunForShutdown): recovery state awaiting_runner_reattach and the lease time set to the shutdown.
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS), failureCode: NATIVE_RETAINED_OWNER_WAIT,
      recoveryState: "awaiting_runner_reattach", leaseOwner: null, leaseExpiresAt: shutdownAt, controllerBootId: rowBoot,
      recoveryHistory: [{ at: shutdownAt.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM",
        processPid: null, processStartedAt: null }],
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        message: "Waiting for the retained native controller owner to release its lease.",
        providerSessionEstablished: false, providerEventsExist: false,
        ...(input.namesOwner === false ? {} : { waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBoot, since } }) } });
    return { companyId, agentId, issueId, runId };
  }

  /** The per-run re-check of the live-recovery worker (heartbeat/recovery.ts passes deferIneligible: false). */
  const recheck = (runId: string, now = new Date()) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const read = async (runId: string, issueId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { run, coordinator, issue };
  };

  // RED. The wait's own bound (WARM_OWNER_HANDOVER_TIMEOUT_MS, 10 min) ends a waiter only when a controller claims it:
  // the claim's admission refuses first (task not todo/in_progress/in_review), and the refusal only re-arms the re-check
  // (+30 s). So a waiter on a task that refuses it stays running and holds the task's execution lock for as long as the
  // task refuses, whatever its bound and although both boots are gone.
  for (const status of ["blocked", "done"]) {
    it(`does not keep the run and the task's execution lock 28 h past the bound (task ${status})`, async () => {
      const seeded = await waiter({ status, namesOwner: true });
      await recheck(seeded.runId);
      // A later re-check at its re-armed time decides the same way.
      await recheck(seeded.runId, new Date(Date.now() + 31_000));
      const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
      expect({ runStatus: run.status, executionLock: issue.executionRunId === seeded.runId },
        `phase ${coordinator.phase}, ${coordinator.failureCode}`).toEqual({ runStatus: expect.not.stringMatching(/^running$/),
        executionLock: false });
      // The session stays with the task.
      expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
    }, 30_000);
  }

  // RED. A wait that names no warm owner (the retained-owner wait: the source run's lease) is not re-armed when the task
  // refuses it: the per-run re-check writes nothing, so nothing looks at it again.
  it("is looked at again (or ended) after a refusal when its wait names no warm owner", async () => {
    const seeded = await waiter({ status: "blocked", namesOwner: false });
    await recheck(seeded.runId);
    const { run, coordinator } = await read(seeded.runId, seeded.issueId);
    const dueAgain = (coordinator.nextAttemptAt?.getTime() ?? 0) > Date.now();
    expect({ dueAgainOrEnded: dueAgain || run.status !== "running" },
      `next attempt ${coordinator.nextAttemptAt?.toISOString()}, run ${run.status}`).toEqual({ dueAgainOrEnded: true });
  }, 30_000);

  // What must still work.
  it("is adopted by a live controller's re-check once its task admits it, keeping the session", async () => {
    const seeded = await waiter({ status: "in_progress", namesOwner: true });
    const claims = await recheck(seeded.runId);
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "running", phase: "observed", lock: true });
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  // What the end must not touch (a waiter holds no session of its own: it did no provider work and has no checkpoint
  // authority). Its session, the task's session pointer and its trace so far read back the same; the end only adds.
  it("ends without changing the session, the task's session pointer or the trace written before the end", async () => {
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    await db.insert(agentTaskSessions).values({ companyId: seeded.companyId, agentId: seeded.agentId, adapterType: "paperclip_runner",
      taskKey: seeded.issueId, sessionParamsJson: { sessionId: "kept-provider-session" }, sessionDisplayId: "kept-provider-session" });
    await db.update(heartbeatRuns).set({ nextEventSeq: 3 }).where(eq(heartbeatRuns.id, seeded.runId));
    await db.insert(heartbeatRunEvents).values([1, 2].map(seq => ({ companyId: seeded.companyId, runId: seeded.runId,
      agentId: seeded.agentId, seq, eventType: "native.recovery.transition", stream: "system", level: "info",
      message: `earlier trace ${seq}`, payload: { seq } })));
    const digest = async () => {
      const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
      const pointer = await db.select({ params: agentTaskSessions.sessionParamsJson, display: agentTaskSessions.sessionDisplayId,
        lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, seeded.issueId));
      const trace = await db.select({ seq: heartbeatRunEvents.seq, type: heartbeatRunEvents.eventType, message: heartbeatRunEvents.message,
        payload: heartbeatRunEvents.payload, at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, seeded.runId), sql`${heartbeatRunEvents.seq} < 3`)).orderBy(asc(heartbeatRunEvents.seq));
      return createHash("sha256").update(JSON.stringify({ session: run.profile?.sessionCheckpoint, pointer, trace })).digest("hex");
    };
    const before = await digest();
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
    expect(await digest()).toBe(before);
    const added = await db.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, seeded.runId), sql`${heartbeatRunEvents.seq} >= 3`));
    expect(added.map(event => (event.payload as Record<string, unknown>)?.code)).toEqual(["native_warm_owner_handover_timeout"]);
  }, 30_000);

  // The input that came while it waited stays unread: the end does not take it, and the run after the unblock carries it.
  it("leaves a person's message sent while it waited for the run after the unblock", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    const service = heartbeatService(db);
    const [comment] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user",
      authorUserId: "test-board", body: "TEST: please continue with the next step" }).returning();
    await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: "test-board",
      payload: { issueId: seeded.issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId: seeded.issueId, wakeCommentId: comment.id, source: "issue.comment" } })
      .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
    const saved = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`));
    const [waiting] = await saved();
    expect(waiting, "the message's wake").toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
    // Not consumed by the end.
    expect((await saved())[0]).toMatchObject({ id: waiting.id, status: "deferred_issue_execution", runId: null });
    // A person unblocks the task (blocked -> todo): the board's update wakes the assignee (routes/issues.ts).
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, seeded.issueId));
    await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed",
      payload: { issueId: seeded.issueId, mutation: "update" }, requestedByActorType: "user", requestedByActorId: "test-board",
      contextSnapshot: { issueId: seeded.issueId, source: "issue.status_change" } })
      .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId)));
    expect(next, "the run after the unblock").toHaveLength(1);
    const context = next[0].contextSnapshot as Record<string, unknown> | null;
    expect([context?.wakeCommentId, ...((context?.wakeCommentIds as unknown[] | undefined) ?? [])]).toContain(comment.id);
    await service.drainActiveRunExecutions?.();
  }, 60_000);

  // A person's Stop is fenced on the run before its cancellation is dispatched (heartbeat/run-control.ts). A re-check in
  // that gap must not end the run at the bound: the Stop settles as the person's Stop.
  it("leaves a person's Stop fenced on the run to settle as that Stop, past the bound", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    const attribution = { cancelledByActorType: "user", cancelledByUserId: "test-board" };
    // The Stop's fence as run-control commits it, before the cancellation is dispatched.
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    await db.update(heartbeatRuns).set({ resultJson: { ...(current.resultJson ?? {}), ...attribution,
      cancellation: requestedRunCancellation(attribution, "Stopped from the board"),
      startupCancellation: { requestedAt: new Date().toISOString(), errorCode: "cancelled", beforeNativeSelection: false } } })
      .where(eq(heartbeatRuns.id, seeded.runId));
    expect(await recheck(seeded.runId)).toEqual([]);
    const fenced = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: fenced.run.status, lock: fenced.issue.executionRunId === seeded.runId }, `${fenced.run.errorCode}`)
      .toEqual({ runStatus: "running", lock: true });
    // The Stop goes on and settles as the person's.
    await heartbeatService(db).cancelRun(seeded.runId, "Stopped from the board", { resultJson: attribution });
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, timeout: [run.errorCode, coordinator.failureCode].includes("native_warm_owner_handover_timeout"),
      lock: issue.executionRunId === seeded.runId }).toEqual({ runStatus: "cancelled", timeout: false, lock: false });
    expect(readRunCancellation(run.resultJson)).toMatchObject({ source: "operator", initiator: { type: "user", id: "test-board" } });
  }, 60_000);

  // The run's own claimed wake is settled with the run, as a run's end settles it, so nothing reads it as still live.
  it("settles the run's own wake when it ends at the bound", async () => {
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      runId: seeded.runId, source: "automation", reason: "issue_commented", status: "claimed",
      payload: { issueId: seeded.issueId } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id }).where(eq(heartbeatRuns.id, seeded.runId));
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
    const [settled] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
    expect({ status: settled.status, finished: settled.finishedAt !== null, runId: settled.runId })
      .toEqual({ status: "failed", finished: true, runId: seeded.runId });
  }, 30_000);

  it("ends on a person's Stop and frees the task's execution lock", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    await heartbeatService(db).cancelRun(seeded.runId, "Stopped from the board", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: "test-board" } });
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "cancelled", phase: "terminal_failure", lock: false });
    expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
  }, 60_000);
});
