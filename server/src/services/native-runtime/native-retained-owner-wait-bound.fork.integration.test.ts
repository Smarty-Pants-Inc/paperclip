import { createHash, randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { deferNativeControllerRecovery, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A retained-owner wait: the run waits for the source run's lease (resolveNativeControllerRecovery,
// assertNativeRetainedSandboxBinding), so it names no owner run or boot. The executor writes it through
// deferNativeControllerRecovery without `waitingForOwner`, so it records no start either. When its task then refuses
// the resume claim (here: the task is blocked), the re-check re-arms it every 30 s and nothing ends it: a task that
// stays blocked keeps a `running` run, its execution lock and a run slot with no bound.
describe("a retained-owner wait whose task refuses it", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-retained-owner-wait-bound-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };

  /** An admitted run that has not reached the provider, holding its task's execution lock. Its admission then meets a
   * retained owner and the executor writes the wait, as native-session-executor.ts does on that outcome. */
  async function retainedOwnerWaiter(input: { sourceRunId?: string } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Retained owner wait", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, retryAt: new Date(Date.now() + 30_000),
      ...(input.sourceRunId ? { waitingOnRunId: input.sourceRunId } : {}) });
    return { companyId, agentId, issueId, runId };
  }

  /** The per-run re-check of the live-recovery worker (heartbeat/recovery.ts passes deferIneligible: false). */
  const recheck = (runId: string, now: Date) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const read = async (runId: string, issueId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { run, coordinator, issue };
  };

  it("is written as a wait that names no owner", async () => {
    const seeded = await retainedOwnerWaiter();
    const { coordinator } = await read(seeded.runId, seeded.issueId);
    expect(coordinator).toMatchObject({ phase: "retryable_failure", failureCode: NATIVE_RETAINED_OWNER_WAIT, leaseOwner: null });
    expect((coordinator.failureDetail as Record<string, unknown>)?.waitingForOwner).toBeUndefined();
  }, 30_000);

  // Within the bound a refused wait is re-checked and left as it is (the Dec 18 ruling).
  it("is re-checked and left running within the bound", async () => {
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    const at = new Date(Date.now() + 31_000);
    expect(await recheck(seeded.runId, at)).toEqual([]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "running", phase: "retryable_failure", lock: true });
    expect(coordinator.nextAttemptAt!.getTime()).toBeGreaterThan(at.getTime());
  }, 30_000);

  // RED. Past the bound (measured from when the wait began) it is still running and holds the lock: no start is
  // recorded and no owner is named, so the refused-waiter end does not apply to it.
  for (const waited of [{ label: "past the bound", ms: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 }, { label: "28 h", ms: 28 * 3_600_000 }]) {
    it(`does not keep the run and the task's execution lock ${waited.label} after its wait began (task blocked)`, async () => {
      const seeded = await retainedOwnerWaiter();
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
      // Re-checked every 30 s while blocked, then once more past the bound.
      expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
      expect(await recheck(seeded.runId, new Date(Date.now() + waited.ms))).toEqual([]);
      const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
      expect({ runStatus: run.status, executionLock: issue.executionRunId === seeded.runId },
        `phase ${coordinator.phase}, ${coordinator.failureCode}`).toEqual({ runStatus: expect.not.stringMatching(/^running$/),
        executionLock: false });
      // The session stays with the task.
      expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
    }, 30_000);
  }

  // A wait written before starts were recorded (a row from an earlier release) has no start of its own: it is bounded
  // from the run's start, since a waiter did no provider work before it began waiting.
  async function legacyWaiter(startedAgoMs: number | null) {
    const seeded = await retainedOwnerWaiter();
    const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, seeded.runId));
    const { waitingSince: _dropped, ...detail } = row.failureDetail as Record<string, unknown>;
    await db.update(nativeRunFinalizations).set({ failureDetail: detail }).where(eq(nativeRunFinalizations.runId, seeded.runId));
    await db.update(heartbeatRuns).set({ startedAt: startedAgoMs === null ? null : new Date(Date.now() - startedAgoMs) })
      .where(eq(heartbeatRuns.id, seeded.runId));
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    return seeded;
  }

  it("ends a wait with no recorded start once the bound has passed since its run started", async () => {
    const seeded = await legacyWaiter(28 * 3_600_000);
    expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, errorCode: run.errorCode, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "failed", errorCode: "native_warm_owner_handover_timeout", phase: "terminal_failure", lock: false });
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  it("leaves a wait with no recorded start as it is while its run started within the bound", async () => {
    const seeded = await legacyWaiter(60_000);
    expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "running", phase: "retryable_failure", lock: true });
  }, 30_000);

  // A wait with no recorded start whose run has no start either is not left unbounded: its first refused re-check
  // records the start, and the bound runs from there.
  it("bounds a wait with no recorded start and no run start from its first refused re-check", async () => {
    const seeded = await legacyWaiter(null);
    const first = new Date(Date.now() + 31_000);
    expect(await recheck(seeded.runId, first)).toEqual([]);
    const { run: waiting, coordinator } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: waiting.status, waitingSince: (coordinator.failureDetail as Record<string, unknown>)?.waitingSince })
      .toEqual({ runStatus: "running", waitingSince: first.toISOString() });
    expect(await recheck(seeded.runId, new Date(first.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS - 1_000))).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("running");
    // The next re-check due after the bound (re-armed 30 s at a time, so it may come up to 30 s past it).
    expect(await recheck(seeded.runId, new Date(first.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 30_000))).toEqual([]);
    const { run, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, lock: issue.executionRunId === seeded.runId }).toEqual({ runStatus: "failed", lock: false });
  }, 30_000);

  it("names the run it waited on when ending, and keeps its start across a later wait", async () => {
    const sourceRunId = randomUUID();
    const seeded = await retainedOwnerWaiter({ sourceRunId });
    const { coordinator: first } = await read(seeded.runId, seeded.issueId);
    expect(first.failureDetail).toMatchObject({ waitingOnRunId: sourceRunId, waitingSince: expect.any(String) });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    expect(await recheck(seeded.runId, new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000))).toEqual([]);
    const { coordinator } = await read(seeded.runId, seeded.issueId);
    expect(coordinator.failureDetail).toMatchObject({ waitingSince: (first.failureDetail as Record<string, unknown>).waitingSince,
      waitingOnRunId: sourceRunId });
    const [event] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, seeded.runId), sql`${heartbeatRunEvents.payload}->>'code' = 'native_warm_owner_handover_timeout'`));
    expect(event?.payload).toMatchObject({ ownerRunId: sourceRunId, ownerControllerBootId: null });
  }, 30_000);

  // The same conditions as a named wait's end: only a wait that holds no session ends, the session, the task's
  // session pointer and the earlier trace read back the same, and a message sent while it waited is not consumed.
  it("is not ended past the bound once its run has provider evidence", async () => {
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    await db.update(heartbeatRuns).set({ nextEventSeq: 2 }).where(eq(heartbeatRuns.id, seeded.runId));
    await db.insert(heartbeatRunEvents).values({ companyId: seeded.companyId, runId: seeded.runId, agentId: seeded.agentId, seq: 1,
      eventType: "session.started", stream: "system", level: "info", message: "provider session", payload: {} });
    expect(await recheck(seeded.runId, new Date(Date.now() + 28 * 3_600_000))).toEqual([]);
    const { run, coordinator } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase }).toEqual({ runStatus: "running", phase: "retryable_failure" });
  }, 30_000);

  it("ends without changing the session, the task's session pointer or the trace written before the end", async () => {
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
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
    expect(await recheck(seeded.runId, new Date(Date.now() + 28 * 3_600_000))).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
    expect(await digest()).toBe(before);
    const added = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, seeded.runId), sql`${heartbeatRunEvents.seq} >= 3`));
    expect(added.map(event => (event.payload as Record<string, unknown>)?.code)).toEqual(["native_warm_owner_handover_timeout"]);
  }, 30_000);

  it("leaves a person's message sent while it waited for the run after the unblock", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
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
    expect(await recheck(seeded.runId, new Date(Date.now() + 28 * 3_600_000))).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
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

  // An earlier attempt of the waiter may have opened a raw provider trace capture (the debug trace setting). Its
  // teardown leaves the capture open while a same-run resume is scheduled, so the run's end is the capture's terminal
  // boundary: the end settles the capture's record, and never deletes it or its file.
  it("settles an open raw provider trace capture when it ends, and keeps the trace", async () => {
    const { existsSync } = await import("node:fs");
    const { providerTraceStore } = await import("../provider-trace-store.js");
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    const store = providerTraceStore(db);
    const capture = await store.prepare({ runId: seeded.runId, companyId: seeded.companyId, provider: "codex", requestedBy: "test-board" });
    expect(capture.metadata.status).toBe("capturing");
    expect(await recheck(seeded.runId, new Date(Date.now() + 28 * 3_600_000))).toEqual([]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("failed");
    const settled = await store.getByRun(seeded.runId, seeded.companyId);
    expect({ status: settled?.status, deleted: settled?.deletedAt ?? null, file: existsSync(capture.path) })
      .toEqual({ status: expect.not.stringMatching(/^capturing$/), deleted: null, file: true });
  }, 30_000);
});
