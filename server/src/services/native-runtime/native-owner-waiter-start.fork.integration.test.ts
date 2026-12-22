import { createHash, randomUUID } from "node:crypto";
import { appendFile, readFile } from "node:fs/promises";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, issueTreeHolds,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { listReusableSandboxLeaseCandidates } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { registerProviderTraceRetentionWork } from "../provider-trace-retention-work.js";
import { providerTraceStore } from "../provider-trace-store.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { deferNativeControllerRecovery, deferNativeRunForBusyAgentDirectory, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// The task's previous run ended well on another controller, which kept the session warm and left the task blocked. The
// next wake's run was claimed here, met that warm owner and waits for it. It has done nothing yet, so whether it may go
// on is the question its own wake asked when it started, read again, and not the stricter rule of a run that broke.
describe("a run that only waited for another controller's warm session", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  const person = "test-board";
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-owner-waiter-start-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: person, name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  type Wake = "issue_commented" | "issue_assigned";

  async function task(input: { status: string; blocker?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), blockerId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Owner waiter", issuePrefix: randomUUID().slice(0, 8), defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Task agent", status: "idle", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home, lifecycleMode: "warm" } });
    await db.insert(issues).values([
      { id: issueId, companyId, title: "The task", status: input.status, assigneeAgentId: agentId, responsibleUserId: person,
        workspaceSelection: { version: 1 as const, source: "explicit" as const, selection: { kind: "task_directory" as const } } },
      { id: blockerId, companyId, title: "The blocker", status: "todo", responsibleUserId: person }]);
    if (input.blocker) await block({ companyId, issueId, blockerId });
    return { companyId, agentId, issueId, blockerId };
  }
  type Task = Awaited<ReturnType<typeof task>>;
  const block = (t: Pick<Task, "companyId" | "issueId" | "blockerId">) => db.insert(issueRelations)
    .values({ companyId: t.companyId, issueId: t.blockerId, relatedIssueId: t.issueId, type: "blocks" });
  const say = async (t: Task, body = "Please go on with this.") => (await db.insert(issueComments).values({ companyId: t.companyId,
    issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning())[0]!.id;

  /** The previous run (the warm owner, on another controller) and the run that waits for it, written by the real wait. */
  async function waiter(t: Task, input: { wake: Wake; comments?: string[]; released?: boolean; payload?: Record<string, unknown> }) {
    const sessionId = randomUUID(), providerSessionId = randomUUID();
    const owner = { runId: randomUUID(), controllerBootId: randomUUID() }, runId = randomUUID();
    const comments = input.comments ?? [];
    const checkpoint = (id: string) => ({ providerSessionId, sessionId: providerSessionId, backendKind: "runner", driverKind: "codex",
      providerIdentity: { kind: "codex" }, activeTurnId: null, cursor: null,
      identity: { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, sessionId, runId: id } });
    const nativeExecutionInput = { schema: "paperclip.native-execution-input.v1", task: { prompt: "Go on." },
      session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 900_000 } } };
    const before = new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values({ id: owner.runId, companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
      nativeSessionId: sessionId, runtimeMode: "native", status: "succeeded", invocationSource: "assignment", createdAt: before, startedAt: before,
      finishedAt: before, contextSnapshot: { issueId: t.issueId },
      runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: checkpoint(owner.runId) } });
    await db.insert(nativeRunFinalizations).values({ companyId: t.companyId, issueId: t.issueId, ...owner, phase: "committed" });
    const context = { issueId: t.issueId, taskId: t.issueId, wakeReason: input.wake,
      ...(input.wake === "issue_commented" ? { source: "issue.comment" } : { source: "issue.assigned" }),
      ...(comments.length ? { wakeCommentId: comments.at(-1), commentId: comments.at(-1), wakeCommentIds: comments } : {}) };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, runId, status: "claimed",
      source: "automation", triggerDetail: "system", reason: input.wake, requestedByActorType: "user", requestedByActorId: person,
      claimedAt: new Date(), payload: { issueId: t.issueId, ...(comments.length ? { commentId: comments.at(-1), mutation: "comment" } : {}),
        _paperclipWakeContext: context, ...input.payload } }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
      nativeSessionId: sessionId, runtimeMode: "native", status: "running", invocationSource: "automation", startedAt: new Date(),
      wakeupRequestId: wake!.id, contextSnapshot: context, runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: checkpoint(runId) } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, t.issueId));
    await db.insert(nativeRunFinalizations).values({ companyId: t.companyId, issueId: t.issueId, runId, phase: "observed" });
    await deferNativeControllerRecovery(db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, runId, retryAt: new Date(0), waitingForOwner: owner });
    if (input.released !== false) await recordWarmSessionOwnerClosed(db, { companyId: t.companyId, ...owner });
    return { runId, owner, wakeId: wake!.id };
  }

  const due = (runId: string, now = new Date()) => claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: "waiter", now,
    deferIneligible: false, onError: error => { throw error; } });
  const pastBound = () => new Date(Date.now() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
  const read = async (t: Task, runId: string) => ({
    run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
    issue: (await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!,
    owner: (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!,
    holds: await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId)),
  });
  /** Every saved receipt that carries one of these messages and has no run yet. */
  const inLine = async (t: Task, ids: string[]) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, t.companyId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]))))
    .filter(wake => ids.some(id => JSON.stringify(wake.payload).includes(id)));
  const handBacks = async (t: Task) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
    sql`${agentWakeupRequests.payload} ? 'handedBackInput'`));

  describe("starts when the start rule of its own wake admits it", () => {
    it.each([
      { name: "a person's message on a task left 'blocked'", status: "blocked", blocker: false, wake: "issue_commented" as Wake },
      { name: "a person's message with an open dependency, task blocked", status: "blocked", blocker: true, wake: "issue_commented" as Wake },
      { name: "a person's message with an open dependency, task in progress", status: "in_progress", blocker: true, wake: "issue_commented" as Wake },
      { name: "an assignment on a task left 'blocked' with no open dependency", status: "blocked", blocker: false, wake: "issue_assigned" as Wake },
    ])("$name", async ({ status, blocker, wake }) => {
      const t = await task({ status, blocker });
      const comments = wake === "issue_commented" ? [await say(t)] : [];
      const w = await waiter(t, { wake, comments });
      expect((await due(w.runId)).map(claim => claim.runId)).toEqual([w.runId]);
      const after = await read(t, w.runId);
      expect(after.run.status).toBe("running");
      expect(after.owner).toMatchObject({ phase: "observed", attempt: 0 });
      expect(after.issue).toMatchObject({ status, executionRunId: w.runId });
      expect(after.holds).toEqual([]);
      // It is an ordinary turn, not a stalled-blocker notice.
      expect(JSON.stringify(after.owner.recoveryHistory)).not.toContain("blockerStallWakeId");
    }, 30_000);

    // Its preparation can fail after that claim, still before any provider work: the same rule judges it again.
    it("is judged by the same rule after a preparation that failed before any provider work", async () => {
      const t = await task({ status: "blocked", blocker: true });
      const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)] });
      const [claim] = await due(w.runId);
      expect(await handBackFailedResumePreparation({ db, companyId: t.companyId, ...claim!, nextAttemptAt: new Date(0),
        failure: describeReattachPreparationFailure(new Error("agent_files_copy_insert_failed"), "instructions") })).toMatchObject({ outcome: "handed_back" });
      expect((await due(w.runId)).map(c => c.runId)).toEqual([w.runId]);
    }, 30_000);

    // The control: the same message, the same blocked task, no owner elsewhere. The queue starts it at once.
    it.each([{ blocker: false }, { blocker: true }])("control: on one controller the same message starts at once (open dependency: $blocker)", async ({ blocker }) => {
      const t = await task({ status: "blocked", blocker });
      const id = await say(t);
      let open!: () => void;
    const started = new Set<string>();
      const gate = new Promise<void>(resolve => { open = resolve; });
      const service = heartbeatService(db, { beforeNativeRuntimeSelection: async runId => { started.add(runId); await gate; throw new Error("end of fixture"); } });
      try {
        await service.wakeup(t.agentId, commentWake(t, id));
        await service.resumeQueuedRuns();
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, t.companyId));
        await vi.waitFor(() => expect(started.has(run!.id)).toBe(true), { timeout: 10_000 });
        expect((await read(t, run!.id)).run).toMatchObject({ status: "running", contextSnapshot: { wakeCommentId: id } });
      } finally { open(); await service.drainActiveRunExecutions(); }
    }, 45_000);
  });

  const commentWake = (t: Task, id: string) => ({ source: "automation" as const, triggerDetail: "system" as const, reason: "issue_commented",
    requestedByActorType: "user" as const, requestedByActorId: person, payload: { issueId: t.issueId, commentId: id, mutation: "comment" },
    contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: id, wakeReason: "issue_commented", source: "issue.comment" } });

  describe("when the start rule refuses it", () => {
    it("ends at once with the true reason, no hold, and a person's message back in line as theirs", async () => {
      const t = await task({ status: "in_progress" });
      const ids = [await say(t, "First."), await say(t, "Second.")];
      const w = await waiter(t, { wake: "issue_assigned", comments: ids });
      await block(t);
      expect(await due(w.runId)).toEqual([]);
      const after = await read(t, w.runId);
      expect(after.run).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked" });
      expect(after.run.error).not.toContain("did not hand it over");
      expect(after.owner).toMatchObject({ phase: "terminal_failure", failureCode: "issue_dependencies_blocked", nextAttemptAt: null, leaseOwner: null });
      expect(after.issue).toMatchObject({ status: "in_progress", executionRunId: null });
      expect(after.holds).toEqual([]);
      const saved = await inLine(t, ids);
      expect(saved).toHaveLength(1);
      expect(saved[0]).toMatchObject({ requestedByActorType: "user", requestedByActorId: person, runId: null });
      expect((saved[0]!.payload as Record<string, any>)._paperclipWakeContext.wakeCommentIds).toEqual(ids);
      // The next look changes nothing: ended once, handed back once.
      expect(await due(w.runId, pastBound())).toEqual([]);
      expect(await handBacks(t)).toHaveLength(1);
    }, 30_000);

    it("lets what waited behind it go on, and answers each message once", async () => {
      const t = await task({ status: "in_progress" });
      const own = await say(t, "Carried by the waiter."), behind = await say(t, "Sent while it waited.");
      const w = await waiter(t, { wake: "issue_assigned", comments: [own] });
      await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, status: "deferred_issue_execution", source: "automation",
        reason: "issue_execution_deferred", requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: behind,
          mutation: "comment", _paperclipWakeContext: commentWake(t, behind).contextSnapshot } });
      await block(t);
      await due(w.runId);
      let open!: () => void;
      const gate = new Promise<void>(resolve => { open = resolve; });
      const service = heartbeatService(db, { beforeNativeRuntimeSelection: async () => { await gate; throw new Error("end of fixture"); } });
      try {
        for (let pass = 0; pass < 3; pass++) await service.resumeDeferredExecutionReceipts({ companyId: t.companyId });
        const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId),
          ne(heartbeatRuns.id, w.runId), ne(heartbeatRuns.id, w.owner.runId)));
        const saved = await inLine(t, [own, behind]);
        for (const id of [own, behind]) {
          const carriers = runs.filter(run => JSON.stringify(run.contextSnapshot).includes(id)).length;
          const waiting = saved.filter(wake => wake.runId === null && JSON.stringify(wake.payload).includes(id)).length;
          expect(carriers + waiting, `message ${id === own ? "own" : "behind"}`).toBe(1);
        }
        expect(runs.length).toBeGreaterThan(0);
      } finally { open(); await service.drainActiveRunExecutions(); }
    }, 45_000);

    // The same message can meet a third controller's warm session and wait again. It is not passed round: one hand-back,
    // then the run keeps its place, and starts when its start rule admits it.
    it("hands the same wake back at most once, then keeps its place on a third controller", async () => {
      const t = await task({ status: "in_progress" });
      const id = await say(t);
      const first = await waiter(t, { wake: "issue_assigned", comments: [id] });
      await block(t);
      expect(await due(first.runId)).toEqual([]);
      const [handed] = await handBacks(t);
      expect(handed, "the first hand-back").toBeTruthy();
      // The handed-back receipt becomes a run on a third controller, which waits there and is refused again.
      await db.update(agentWakeupRequests).set({ status: "coalesced" }).where(eq(agentWakeupRequests.id, handed!.id));
      const second = await waiter(t, { wake: "issue_assigned", comments: [id],
        payload: { handedBackInput: (handed!.payload as Record<string, unknown>).handedBackInput } });
      const count = (await handBacks(t)).length;
      const before = Date.now();
      expect(await due(second.runId)).toEqual([]);
      const waiting = await read(t, second.runId);
      expect(waiting.run.status).toBe("running");
      expect(waiting.owner).toMatchObject({ phase: "retryable_failure", failureCode: NATIVE_RETAINED_OWNER_WAIT });
      expect(waiting.owner.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 25_000);
      expect((await handBacks(t)).length, "no second hand-back").toBe(count);
      await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, t.issueId));
      expect((await due(second.runId, new Date(Date.now() + 31_000))).map(claim => claim.runId)).toEqual([second.runId]);
    }, 45_000);
  });

  describe("what stays as it was", () => {
    it("a run that did provider work keeps the strict rule", async () => {
      const t = await task({ status: "blocked" });
      const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)] });
      await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: w.runId, seq: 999, eventType: "turn.started" });
      expect(await due(w.runId)).toEqual([]);
      expect((await read(t, w.runId)).run.status).toBe("running");
    }, 30_000);

    it("a person's Stop wins", async () => {
      const t = await task({ status: "blocked" });
      const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)] });
      await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user", cancelledByUserId: person,
        executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, w.runId));
      const before = await read(t, w.runId);
      expect(await due(w.runId)).toEqual([]);
      expect((await read(t, w.runId)).run).toEqual(before.run);
      expect(await handBacks(t)).toEqual([]);
    }, 30_000);

    it("a pause wins, and the run goes on by itself once the pause is lifted", async () => {
      const t = await task({ status: "blocked" });
      const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)] });
      const [hold] = await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active" }).returning();
      expect(await due(w.runId)).toEqual([]);
      expect((await read(t, w.runId)).run.status).toBe("running");
      expect(await handBacks(t)).toEqual([]);
      await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date() }).where(eq(issueTreeHolds.id, hold!.id));
      expect((await due(w.runId, new Date(Date.now() + 31_000))).map(claim => claim.runId)).toEqual([w.runId]);
    }, 30_000);
  });

  // A claim the start rule admitted can come back before any provider work: its preparation failed, or the agent's files
  // were busy. It still only waited, so the deadline of the wait it first named still ends it, whatever refuses it then.
  const returned = ["resume_preparation_failed", "agent_directory_operation_busy"] as const;
  const giveBackClaim = async (t: Task, runId: string, code: typeof returned[number]) => {
    const [claim] = await due(runId);
    expect(claim?.runId).toBe(runId);
    if (code === "agent_directory_operation_busy") {
      expect(await deferNativeRunForBusyAgentDirectory(db, { companyId: t.companyId, runId, leaseOwner: claim!.leaseOwner, maxDeferrals: 3,
        retryAt: new Date(0) })).toBe("deferred");
    } else {
      expect(await handBackFailedResumePreparation({ db, companyId: t.companyId, ...claim!, nextAttemptAt: new Date(0),
        failure: describeReattachPreparationFailure(new Error("agent_files_copy_insert_failed"), "instructions") })).toMatchObject({ outcome: "handed_back" });
    }
    expect((await read(t, runId)).owner).toMatchObject({ phase: "retryable_failure", failureCode: code, attempt: 0 });
  };
  const pause = async (t: Task) => (await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause",
    status: "active" }).returning())[0]!.id;
  const at = (seconds: number) => new Date(Date.now() + seconds * 1_000);

  describe.each(returned)("a start-rule claim that came back (%s)", code => {
    it("ends at the first named deadline although the task is paused, once, its message back in line", async () => {
      const t = await task({ status: "blocked", blocker: true });
      const id = await say(t);
      const w = await waiter(t, { wake: "issue_commented", comments: [id] });
      await giveBackClaim(t, w.runId, code);
      await pause(t);
      // Before the deadline the pause only holds it.
      expect(await due(w.runId, at(300))).toEqual([]);
      expect((await read(t, w.runId)).run.status).toBe("running");
      expect(await handBacks(t)).toEqual([]);
      for (const seconds of [601, 661]) {
        expect(await due(w.runId, at(seconds))).toEqual([]);
        const after = await read(t, w.runId);
        expect(after.run).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
        expect(after.run.error).not.toContain("did not hand it over");
        expect(after.owner).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null, leaseOwner: null });
        expect(after.issue).toMatchObject({ status: "blocked", executionRunId: null });
        expect(after.holds).toEqual([]);
        expect(await handBacks(t)).toHaveLength(1);
        expect(await inLine(t, [id])).toHaveLength(1);
      }
    }, 30_000);

    it.each(["Stop", "provider work"])("is left alone past the deadline by: %s", async reason => {
      const t = await task({ status: "blocked" });
      const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)] });
      await giveBackClaim(t, w.runId, code);
      if (reason === "Stop") await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user", cancelledByUserId: person,
        executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, w.runId));
      else await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: w.runId, seq: 999, eventType: "turn.started" });
      expect(await due(w.runId, at(601))).toEqual([]);
      expect((await read(t, w.runId)).run.status).toBe("running");
      expect(await handBacks(t)).toEqual([]);
    }, 30_000);
  });

  // The task was given to another agent while its run waited. The start rule refuses the wake, but a pause and another
  // run of the task are asked first, as for every other refusal.
  it.each(["pause", "competing run"])("ends a waiter of a reassigned task only after this no longer holds it: %s", async held => {
    const t = await task({ status: "in_progress" });
    const id = await say(t);
    const w = await waiter(t, { wake: "issue_assigned", comments: [id] });
    const [other] = await db.insert(agents).values({ companyId: t.companyId, name: "Other agent", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } }).returning();
    await db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, t.issueId));
    const holdId = held === "pause" ? await pause(t) : null;
    const [competing] = held === "pause" ? [] : await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId,
      invocationSource: "automation", status: "scheduled_retry", scheduledRetryReason: "transient_failure", scheduledRetryAt: at(3_600) }).returning();
    expect(await due(w.runId)).toEqual([]);
    expect((await read(t, w.runId)).run.status).toBe("running");
    expect(await handBacks(t)).toEqual([]);
    if (holdId) await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date() }).where(eq(issueTreeHolds.id, holdId));
    else await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, competing!.id));
    expect(await due(w.runId, at(31))).toEqual([]);
    expect((await read(t, w.runId)).run).toMatchObject({ status: "cancelled", errorCode: "issue_assignee_changed" });
    expect(await handBacks(t)).toHaveLength(1);
  }, 30_000);

  // A claimed waiter can also reach the bound inside its attempt: the owner wait itself, or busy agent files. Each end
  // says whether the holder had released, counts only a holder that had not, and hands the message back once.
  it.each([
    { exit: "owner wait", released: true }, { exit: "owner wait", released: false },
    { exit: "busy agent files", released: true }, { exit: "busy agent files", released: false },
  ])("tells the truth when a claimed attempt ends at the bound ($exit, released: $released)", async ({ exit, released }) => {
    const t = await task({ status: "blocked", blocker: true });
    const id = await say(t);
    const w = await waiter(t, { wake: "issue_commented", comments: [id], released });
    // Two earlier ends in the last hour: a third by a holder that had not released names it as wedged.
    await db.insert(heartbeatRunEvents).values([1, 2].map(seq => ({ companyId: t.companyId, agentId: t.agentId, runId: w.owner.runId, seq: 900 + seq,
      eventType: "lifecycle", payload: { code: "native_warm_owner_handover_timeout" } })));
    const [claim] = await due(w.runId);
    await db.update(nativeRunFinalizations).set({ recoveryHistory: sql`jsonb_set(${nativeRunFinalizations.recoveryHistory},
      array[(jsonb_array_length(${nativeRunFinalizations.recoveryHistory}) - 1)::text, 'evidence', 'waitingForOwner', 'since'],
      to_jsonb(${at(-660).toISOString()}::text))` }).where(eq(nativeRunFinalizations.runId, w.runId));
    const scope = { companyId: t.companyId, runId: w.runId, leaseOwner: claim!.leaseOwner, retryAt: at(5) };
    const ended = await (exit === "owner wait"
      ? deferNativeControllerRecovery(db, { ...scope, issueId: t.issueId, agentId: t.agentId, waitingForOwner: w.owner })
      : deferNativeRunForBusyAgentDirectory(db, { ...scope, maxDeferrals: 3 })).then(() => null, (error: Error) => error);
    expect(ended?.name).toBe("NativeWarmOwnerHandoverTimeoutError");
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, w.runId));
    const said = [ended!.message, ...events.map(event => event.message)].join("\n");
    expect.soft(said.includes("did not hand it over"), said).toBe(!released);
    expect.soft(events.filter(event => event.payload?.code === "native_warm_owner_wedged")).toHaveLength(released ? 0 : 1);
    expect.soft(events.find(event => event.payload?.code === "native_warm_owner_handover_timeout")?.payload?.ownerReleased ?? false).toBe(released);
    expect.soft(await handBacks(t), "the message goes back in line once").toHaveLength(1);
    expect.soft(await inLine(t, [id])).toHaveLength(1);
  }, 30_000);

  // A waiter that ends in the database has no executor to close its debug trace. The seal worker closes it, for any reason
  // the start rule gives, and the stored bytes stay as they were written.
  it("seals the debug trace of a waiter that ended at once, without changing its bytes", async () => {
    const t = await task({ status: "in_progress" });
    const w = await waiter(t, { wake: "issue_assigned" });
    const [other] = await db.insert(agents).values({ companyId: t.companyId, name: "Other agent", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } }).returning();
    const traces = providerTraceStore(db);
    const capture = await traces.prepare({ companyId: t.companyId, runId: w.runId, provider: "codex", requestedBy: person,
      assertWriterAuthority: async () => {} });
    const bytes = Buffer.from('{"kind":"metadata","phase":"preparation"}\n');
    await appendFile(capture.path, bytes);
    await db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, t.issueId));
    expect(await due(w.runId)).toEqual([]);
    expect((await read(t, w.runId)).run).toMatchObject({ status: "cancelled", errorCode: "issue_assignee_changed" });
    expect(await traces.getByRun(w.runId, t.companyId)).toMatchObject({ status: "capturing" });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const work = registerProviderTraceRetentionWork(db, coordinator, () => true);
    try {
      await work.ready;
      await expect.poll(() => traces.getByRun(w.runId, t.companyId)).toMatchObject({ status: "incomplete",
        digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}` });
      expect(await readFile(capture.path)).toEqual(bytes);
    } finally { await work.stop(); }
  }, 30_000);

  // Only the session's own box, which the waiter resumed, is kept. A box the waiter made holds no session, and a box that
  // cannot be reused is no use to the next run: both are left to the ordinary cleanup, which ends them.
  it("asks to keep only the session's box, and leaves a release that is already owed as it is", async () => {
    const t = await task({ status: "in_progress" });
    const w = await waiter(t, { wake: "issue_assigned" });
    await block(t);
    const [environment] = await db.insert(environments).values({ name: `Boxes ${w.runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    const owed = { reason: "workspace_retention_busy", attempts: 2, retryAt: at(60).toISOString(), failingSince: at(-60).toISOString(), providerResourceDisposition: "destroy" };
    const box = async (name: string, leasePolicy: string, metadata: Record<string, unknown>) => (await db.insert(environmentLeases).values({
      companyId: t.companyId, environmentId: environment!.id, issueId: t.issueId, heartbeatRunId: w.runId, status: "active", leasePolicy,
      provider: "daytona", providerLeaseId: `${name}-${randomUUID()}`, metadata: { agentId: t.agentId, ...metadata } }).returning())[0]!.id;
    const ids = { session: await box("session", "reuse_by_environment", { sandboxLeaseAcquisition: { outcome: "resumed" } }),
      made: await box("made", "reuse_by_environment", { sandboxLeaseAcquisition: { outcome: "created" } }),
      ephemeral: await box("ephemeral", "ephemeral", { sandboxLeaseAcquisition: { outcome: "resumed" } }),
      owed: await box("owed", "reuse_by_environment", { sandboxLeaseAcquisition: { outcome: "resumed" }, releaseDeferral: owed }) };
    expect(await due(w.runId)).toEqual([]);
    expect((await read(t, w.runId)).run.status).toBe("cancelled");
    const deferral = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!.metadata?.releaseDeferral;
    expect.soft(await deferral(ids.session)).toMatchObject({ reason: "refused_owner_waiter", providerResourceDisposition: "stop_and_retain" });
    expect.soft(await deferral(ids.made)).toBeUndefined();
    expect.soft(await deferral(ids.ephemeral)).toBeUndefined();
    expect.soft(await deferral(ids.owed)).toEqual(owed);
  }, 30_000);

  // The words "did not hand it over" blame a controller. They are for an owner that really still holds the session.
  it.each([{ released: true }, { released: false }])("blames the holder at the bound only when it has not released (released: $released)", async ({ released }) => {
    const t = await task({ status: "blocked" });
    const w = await waiter(t, { wake: "issue_commented", comments: [await say(t)], released });
    await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: w.runId, seq: 999, eventType: "adapter.invoke" });
    if (!released) await db.update(nativeRunFinalizations).set({ leaseOwner: "holder", leaseExpiresAt: new Date(Date.now() + 3_600_000) })
      .where(eq(nativeRunFinalizations.runId, w.owner.runId));
    expect(await due(w.runId, pastBound())).toEqual([]);
    const { run } = await read(t, w.runId);
    expect(run.status).toBe("failed");
    const events = await db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, w.runId));
    const said = [run.error, ...events.map(event => event.message)].join("\n");
    if (released) expect(said).not.toContain("did not hand it over");
    else expect(said).toContain("did not hand it over");
  }, 30_000);

  // Measured on the server: the waiter ended at 0 s, the next run started at 1 s and took a NEW box at 26 s, and the
  // waiter's box came back at 40 s. The next run had the session's backup but not its box, and failed with
  // backup_without_reusable_lease. The next run is let go only when the waiter's box is given back.
  it("keeps the next run queued until the refused waiter's box is given back, then starts it", async () => {
    const t = await task({ status: "blocked" });
    const w = await waiter(t, { wake: "issue_commented", comments: [] });
    await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: w.runId, seq: 999, eventType: "adapter.invoke" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${w.runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    const [box] = await db.insert(environmentLeases).values({ companyId: t.companyId, environmentId: environment!.id, issueId: t.issueId,
      heartbeatRunId: w.runId, status: "active", leasePolicy: "reuse_by_environment", provider: "daytona", providerLeaseId: randomUUID(),
      metadata: { agentId: t.agentId, sandboxLeaseAcquisition: { outcome: "resumed" } } }).returning();
    await due(w.runId, pastBound());
    expect((await read(t, w.runId)).run.status).toBe("failed");
    const [owed] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, box!.id));
    expect.soft(owed!.metadata, "its release is owed at once, and keeps the box").toMatchObject({
      releaseDeferral: { providerResourceDisposition: "stop_and_retain", reason: "refused_owner_waiter" } });
    const id = await say(t, "The next message.");
    let open!: () => void;
    const started = new Set<string>();
    const gate = new Promise<void>(resolve => { open = resolve; });
    const service = heartbeatService(db, { beforeNativeRuntimeSelection: async runId => { started.add(runId); await gate; throw new Error("end of fixture"); } });
    const next = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId),
      ne(heartbeatRuns.id, w.runId), ne(heartbeatRuns.id, w.owner.runId))))[0];
    try {
      await service.wakeup(t.agentId, commentWake(t, id));
      await service.resumeQueuedRuns();
      expect((await next())?.status, "while the waiter still has the box").toBe("queued");
      await db.update(environmentLeases).set({ status: "pending_cleanup", releasedAt: new Date() }).where(eq(environmentLeases.id, box!.id));
      await service.resumeQueuedRuns();
      expect((await next())?.status, "while the box's stop is not confirmed").toBe("queued");
      await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() }).where(eq(environmentLeases.id, box!.id));
      await service.resumeQueuedRuns();
      const nextRunId = (await next())!.id;
      await vi.waitFor(() => expect(started.has(nextRunId)).toBe(true), { timeout: 10_000 });
    } finally { open(); await service.drainActiveRunExecutions(); }
  }, 45_000);

  // The whole road, with the real lease sweep and a sandbox provider: refused at once, the box stopped and KEPT (a
  // cancelled run's lease is otherwise destroyed), and then the same box is the one the task's next run can take.
  it("gives a waiter's box back through the lease sweep, stopped and kept, for the task's next run", async () => {
    const t = await task({ status: "in_progress" });
    const w = await waiter(t, { wake: "issue_assigned" });
    await block(t);
    const config = { provider: "fake", image: "ubuntu:24.04", reuseLease: true };
    const [environment] = await db.insert(environments).values({ name: `Fake ${w.runId}`, driver: "sandbox", config }).returning();
    const [box] = await db.insert(environmentLeases).values({ companyId: t.companyId, environmentId: environment!.id, issueId: t.issueId,
      heartbeatRunId: w.runId, status: "active", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `sandbox://fake/${w.runId}/${randomUUID()}`,
      metadata: { ...config, driver: "sandbox", agentId: t.agentId, sandboxLeaseAcquisition: { outcome: "resumed" } } }).returning();
    const { refusedWaiterHoldingBox } = await import("./native-owner-waiter-start.fork.js");
    const holding = () => refusedWaiterHoldingBox(db, { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, runId: randomUUID() });
    expect(await due(w.runId)).toEqual([]);
    expect((await read(t, w.runId)).run.status).toBe("cancelled");
    expect(await holding()).toBe(w.runId);
    const service = heartbeatService(db);
    await service.reapOrphanedRuns();
    const [after] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, box!.id));
    expect(after).toMatchObject({ status: "released", cleanupStatus: "success", providerLeaseId: box!.providerLeaseId,
      metadata: { sandboxStopAndRetainReceipt: { leaseId: box!.id } } });
    expect(await holding()).toBeNull();
    const candidates = await listReusableSandboxLeaseCandidates(db, { companyId: t.companyId, environmentId: environment!.id,
      executionWorkspaceId: null, issueId: t.issueId, agentId: t.agentId, heartbeatRunId: randomUUID() });
    expect(candidates.map(lease => lease.providerLeaseId)).toEqual([box!.providerLeaseId]);
    await service.drainActiveRunExecutions();
  }, 60_000);
});
