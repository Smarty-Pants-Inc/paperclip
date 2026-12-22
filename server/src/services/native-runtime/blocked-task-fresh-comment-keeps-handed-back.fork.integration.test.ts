import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, controllerInstances, createDb,
  environments, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A person's messages B, A are handed back and deferred on a task the board BLOCKED. A different person then posts an
// ordinary comment C on that blocked task. C's fresh run may take only C; the handed-back B, A must stay deferred and
// must not be adopted into C's run (nor lost or delivered twice). Releasing the block delivers B, A once, in their
// queued order, under their author.
describe("a fresh ordinary comment on a board-blocked task with a person's handed-back messages", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("blocked-task-fresh-comment-handed-back-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values([
      { id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() },
      { id: "test-other", name: "Test Other", email: "other@example.test", emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() },
    ]);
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

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    const rowBoot = await goneBoot(28), ownerBoot = await goneBoot(28);
    await db.insert(companies).values({ id: companyId, name: "Blocked fresh comment waiter", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: "test-other", status: "active", membershipRole: "operator" },
    ]);
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Task agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST blocked task with handed-back input", responsibleUserId: "test-board",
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

  // Seed the waiter's own claimed messages B, A (queued in the person's order B, A, though A was written first), and a
  // board block newer than those messages. Ending the refused waiter hands B, A back as one deferred, marked receipt.
  async function handedBack(seeded: Awaited<ReturnType<typeof seed>>) {
    const [a, b] = await db.insert(issueComments).values([
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: comment A", createdAt: new Date(Date.now() - hours(28) - 2_000) },
      { companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user", authorUserId: "test-board",
        body: "TEST: comment B", createdAt: new Date(Date.now() - hours(28) - 1_000) },
    ]).returning();
    const ids = [b!.id, a!.id]; // B, A: the person's queued order.
    const context = { issueId: seeded.issueId, source: "issue.comment", wakeReason: "issue_commented",
      wakeCommentId: a!.id, commentId: a!.id, wakeCommentIds: ids };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    const [own] = await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: "test-board", requestedAt: a!.createdAt,
      claimedAt: run!.startedAt, runId: seeded.runId,
      payload: { issueId: seeded.issueId, commentId: a!.id, mutation: "comment", _paperclipWakeContext: context } }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "coalesced",
      requestedByActorType: "user", requestedByActorId: "test-board", requestedAt: b!.createdAt, runId: seeded.runId,
      payload: { issueId: seeded.issueId, commentId: b!.id, mutation: "comment", coalescedIntoWakeupRequestId: own!.id,
        _paperclipWakeContext: { ...context, wakeCommentIds: [b!.id] } } });
    await db.update(heartbeatRuns).set({ wakeupRequestId: own!.id, contextSnapshot: context }).where(eq(heartbeatRuns.id, seeded.runId));
    // The board's block, newer than B and A.
    await db.insert(activityLog).values({ companyId: seeded.companyId, actorType: "user", actorId: "test-board", action: "issue.updated",
      entityType: "issue", entityId: seeded.issueId, details: { status: "blocked" }, createdAt: new Date(Date.now() - hours(1)) });

    // The live-recovery re-check of the waiter, past its bound, while the task is blocked: the waiter ends and hands
    // back B, A as one deferred receipt.
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)))[0]!.status).toBe("failed");
    const savedReceipt = async () => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, seeded.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${seeded.issueId}`,
    ))).find(wake => wake.idempotencyKey === `continuous-unanswered:${seeded.runId}`);
    const saved = await savedReceipt();
    const savedIds = (wake: typeof agentWakeupRequests.$inferSelect) =>
      ((wake.payload as Record<string, any>)?._paperclipWakeContext?.wakeCommentIds ?? []) as string[];
    expect(saved, "the handed-back receipt").toBeDefined();
    expect(saved!.status, "the handed-back receipt is deferred").toBe("deferred_issue_execution");
    expect(saved!.runId, "the handed-back receipt has no run").toBeNull();
    expect(savedIds(saved!), "the handed-back order").toEqual(ids);
    expect((saved!.payload as Record<string, any>).handedBackInput, "the receipt is marked as handed back").toMatchObject({
      sourceRunId: seeded.runId, status: "blocked",
    });
    return { a: a!, b: b!, ids, savedReceipt };
  }

  it("keeps B and A deferred, and C's run carries only C", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const handed = await handedBack(seeded);

    // A different person posts an ordinary comment C on the blocked task.
    const [c] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user",
      authorUserId: "test-other", body: "TEST: comment C from a different person" }).returning();
    await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: "test-other",
      payload: { issueId: seeded.issueId, commentId: c.id, mutation: "comment" },
      contextSnapshot: { issueId: seeded.issueId, taskId: seeded.issueId, commentId: c.id, wakeCommentId: c.id,
        source: "issue.comment", wakeReason: "issue_commented" } })
      .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });

    const others = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    const carried = (row: typeof heartbeatRuns.$inferSelect) => {
      const snapshot = row.contextSnapshot as Record<string, unknown> | null;
      return [...new Set([...((snapshot?.wakeCommentIds as string[] | undefined) ?? []), snapshot?.wakeCommentId])]
        .filter((id): id is string => typeof id === "string");
    };
    const cRun = others.find(row => carried(row).includes(c.id));
    const savedAfterC = await handed.savedReceipt();
    const facts = {
      runs: others.map(row => `${row.status}:${row.invocationSource}:${carried(row).join(",")}`),
      cRunCarries: cRun ? carried(cRun) : null,
      handedBack: savedAfterC ? { status: savedAfterC.status, runId: savedAfterC.runId } : null,
    };
    expect(cRun, `C gets a fresh run: ${JSON.stringify(facts)}`).toBeDefined();
    expect(carried(cRun!), `C's run carries only C: ${JSON.stringify(facts)}`).toEqual([c.id]);
    expect(savedAfterC ? { status: savedAfterC.status, runId: savedAfterC.runId } : null,
      `B and A stay deferred as the marked receipt: ${JSON.stringify(facts)}`)
      .toEqual({ status: "deferred_issue_execution", runId: null });
    const carriedByRuns = {
      c: others.filter(row => carried(row).includes(c.id)).length,
      b: others.filter(row => carried(row).includes(handed.b.id)).length,
      a: others.filter(row => carried(row).includes(handed.a.id)).length,
    };
    expect(carriedByRuns, `C is delivered once and B, A not at all while blocked: ${JSON.stringify(facts)}`)
      .toEqual({ c: 1, b: 0, a: 0 });
    await service.drainActiveRunExecutions?.();
  }, 90_000);

  // Control: without a fresh comment, releasing the board's block lets the handed-back receipt run once, carrying B
  // and A in their queued order, under their author.
  it("control: releasing the block delivers B and A once, in order, under their author", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const handed = await handedBack(seeded);

    await db.update(issues).set({ status: "in_review", updatedAt: new Date() }).where(eq(issues.id, seeded.issueId));
    for (let pass = 0; pass < 3; pass++) {
      await service.resumeDeferredExecutionReceipts({ companyId: seeded.companyId });
      await service.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });
      expect(await recheck(seeded.runId, new Date(Date.now() + 120_000 + 31_000 * (pass + 1)))).toEqual([]);
    }

    const others = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId)));
    const carried = (row: typeof heartbeatRuns.$inferSelect) => {
      const snapshot = row.contextSnapshot as Record<string, unknown> | null;
      return [...new Set([...((snapshot?.wakeCommentIds as string[] | undefined) ?? []), snapshot?.wakeCommentId])]
        .filter((id): id is string => typeof id === "string");
    };
    const carrying = others.filter(row => carried(row).some(id => handed.ids.includes(id)));
    const saved = await handed.savedReceipt();
    const facts = { runs: others.map(row => `${row.status}:${carried(row).join(",")}:${row.responsibleUserId}`),
      carrying: carrying.length, receipt: saved ? { status: saved.status, runId: saved.runId } : null };
    expect(carrying.length, `B and A are delivered by exactly one run: ${JSON.stringify(facts)}`).toBe(1);
    expect(carrying[0] ? carried(carrying[0]).filter(id => handed.ids.includes(id)) : [],
      `B and A are carried once, in their queued order: ${JSON.stringify(facts)}`).toEqual(handed.ids);
    expect(carrying[0]?.responsibleUserId, `B and A run under their author: ${JSON.stringify(facts)}`).toBe("test-board");
    expect(saved?.status, `the handed-back receipt is no longer deferred: ${JSON.stringify(facts)}`)
      .not.toBe("deferred_issue_execution");
    expect(saved?.runId, `the handed-back receipt is the delivering run's: ${JSON.stringify(facts)}`)
      .toBe(carrying[0]?.id);
    await service.drainActiveRunExecutions?.();
  }, 90_000);

  // A later authorized follow-up must be judged on its own receipt. A live run holds the task's execution lock while
  // the board block refuses B and A, so the later person message D arrives while they are refused. D must not merge
  // into their refused receipt; once the live run ends, the next fresh comment E adopts D and delivers both, while
  // B and A stay deferred on their own refused receipt.
  it("delivers a later authorized follow-up D while refused B and A stay deferred", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const { PersistedExecutionWaitRefusal } = await import("../deferred-execution-wait.js");
    const seeded = await seed();
    const service = heartbeatService(db);
    const handed = await handedBack(seeded);

    const activeRunId = randomUUID(), activeWakeId = randomUUID();
    const activeAt = new Date();
    const activeContext = { issueId: seeded.issueId, taskId: seeded.issueId, wakeReason: "issue_commented" };
    await db.insert(agentWakeupRequests).values({ id: activeWakeId, companyId: seeded.companyId, agentId: seeded.agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "claimed",
      requestedByActorType: "user", requestedByActorId: "test-other", requestedAt: activeAt, claimedAt: activeAt,
      runId: activeRunId, payload: { issueId: seeded.issueId, mutation: "comment", _paperclipWakeContext: activeContext } });
    await db.insert(heartbeatRuns).values({ id: activeRunId, companyId: seeded.companyId, agentId: seeded.agentId,
      status: "running", runtimeMode: "legacy", contextSnapshot: activeContext, invocationSource: "on_demand",
      startedAt: activeAt, createdAt: activeAt, wakeupRequestId: activeWakeId });
    await db.update(issues).set({ executionRunId: activeRunId, executionLockedAt: activeAt }).where(eq(issues.id, seeded.issueId));

    const post = async (author: string, body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId,
        authorType: "user", authorUserId: author, body }).returning();
      await service.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: author,
        payload: { issueId: seeded.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: seeded.issueId, taskId: seeded.issueId, commentId: comment!.id, wakeCommentId: comment!.id,
          source: "issue.comment", wakeReason: "issue_commented" } })
        .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
      return comment!;
    };
    const d = await post("test-board", "TEST: later authorized follow-up D");

    // The live run ends without touching the board block; the next fresh comment E admits the saved follow-up D.
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), error: "TEST: active run ended" })
      .where(eq(heartbeatRuns.id, activeRunId));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null, updatedAt: new Date() })
      .where(eq(issues.id, seeded.issueId));
    const e = await post("test-other", "TEST: fresh comment E after D");

    const carried = (row: typeof heartbeatRuns.$inferSelect) => {
      const snapshot = row.contextSnapshot as Record<string, unknown> | null;
      return [...new Set([...((snapshot?.wakeCommentIds as string[] | undefined) ?? []), snapshot?.wakeCommentId])]
        .filter((id): id is string => typeof id === "string");
    };
    const others = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
      ne(heartbeatRuns.id, seeded.runId), ne(heartbeatRuns.id, seeded.ownerRunId), ne(heartbeatRuns.id, activeRunId)));
    const saved = await handed.savedReceipt();
    const savedIds = ((saved?.payload as Record<string, any>)?._paperclipWakeContext?.wakeCommentIds ?? []) as string[];
    const dRuns = others.filter(row => carried(row).includes(d.id));
    const bAndARuns = others.filter(row => carried(row).some(id => handed.ids.includes(id)));
    const facts = {
      runs: others.map(row => `${row.status}:${carried(row).join(",")}`),
      dRuns: dRuns.map(row => carried(row)),
      bAndARuns: bAndARuns.map(row => carried(row)),
      receipt: saved ? { status: saved.status, runId: saved.runId, ids: savedIds } : null,
    };
    expect(dRuns.length, `D is delivered by E's run: ${JSON.stringify(facts)}`).toBe(1);
    expect(new Set(carried(dRuns[0]!)), `E's run carries both D and E: ${JSON.stringify(facts)}`)
      .toEqual(new Set([d.id, e.id]));
    expect(saved ? { status: saved.status, runId: saved.runId } : null,
      `B and A stay deferred on their marked receipt: ${JSON.stringify(facts)}`)
      .toEqual({ status: "deferred_issue_execution", runId: null });
    expect(savedIds, `D did not merge into B and A's receipt: ${JSON.stringify(facts)}`).toEqual(handed.ids);
    expect(bAndARuns.length, `B and A are not delivered yet: ${JSON.stringify(facts)}`).toBe(0);
    await service.drainActiveRunExecutions?.();
  }, 90_000);
})
