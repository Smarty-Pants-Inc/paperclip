// test-budget:allow-standalone-db: the restart fixture owns the session database and its clock.
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_MAX_CONSECUTIVE, FRESH_CONTINUATIONS_PER_HOUR, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { RESTART_RETRY_KEY_PREFIX } from "../heartbeat/restart-interrupted-turn.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { EnvironmentProviderUnavailableError } from "../environment-provider-unavailable-error.js";
import { heartbeatService } from "../heartbeat.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";
import { assignedWorkSweep } from "./assigned-work-sweep.js";
import { consecutiveFreshContinuationCount } from "./continuation-ledger.js";

const STEP_MINUTES = 5;

// Real heartbeat, release, settle and recovery passes on simulated hours. The agent's own settings refuse every run
// before provider work (Claude with the computer's own login and a permission mode it can't have), so no start gets better.
describeEmbeddedPostgres("a task whose every run fails", () => {
  const fixture = nativeRestartFixture();

  async function failingTask(input: { agent?: Partial<typeof agents.$inferInsert>; sandboxOutageMinutes?: number } = {}) {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-5-6", homeMode: "preconfigured",
        acpxPermissionMode: "approve-reads", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {}, ...input.agent });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    let minute = 0;
    // The sandbox provider is the process boundary: it starts nothing for a while, and says so the way it does.
    const provider = environmentRuntimeService(db);
    const outageMinutes = input.sandboxOutageMinutes ?? 0;
    const heartbeat = heartbeatService(db, outageMinutes ? { environmentRuntime: { ...provider, acquireRunLease: async lease => {
      if (minute < outageMinutes) throw new EnvironmentProviderUnavailableError({ environmentId: lease.environment.id,
        environmentName: lease.environment.name, driver: "sandbox", evidence: { httpStatus: 429 }, cause: new Error("HTTP 429") });
      return provider.acquireRunLease(lease);
    } } } : {});
    const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    const minuteOf = new Map<string, number>();
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const run of await runs()) if (run.startedAt && !minuteOf.has(run.id)) minuteOf.set(run.id, minute);
    }
    /** Every pass that can start work by itself, for `minutes` of stored time. */
    async function later(minutes: number, until: () => Promise<boolean> = async () => false) {
      for (let passed = 0; passed < minutes && !await until(); passed += STEP_MINUTES) {
        minute += STEP_MINUTES;
        await advanceStoredTime(db, STEP_MINUTES * 60_000);
        resetBacklogContinuationPacingForTests(db);
        await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await settleUnrecoverableExecutions(db);
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        await heartbeat.reconcileStrandedAssignedIssues();
        await heartbeat.promoteDueScheduledRetries();
        await sweep.checkIssue({ companyId, issueId });
        await drain();
      }
    }
    async function retry(input: { initiatedBy?: "restart_recovery" } = {}) {
      const latest = (await runs()).at(-1)!;
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "session", observedRunId: latest.id,
        idempotencyKey: input.initiatedBy ? `${RESTART_RETRY_KEY_PREFIX}${latest.id}` : randomUUID(), ...input });
      expect(receipt).toMatchObject({ accepted: true });
      await heartbeat.resumeTaskRetry(companyId, (receipt as { requestId: string }).requestId);
    }
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    /** A person's message, with the wake its route sends. */
    async function message() {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: "Please try again." }).returning();
      const reopened = (await task()).status === "blocked";
      if (reopened) await db.update(issues).set({ status: "todo" }).where(eq(issues.id, issueId));
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId, commentId: comment!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: owner,
        contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, wakeReason: "issue_commented",
          source: reopened ? "issue.comment.reopen" : "issue.comment" } });
      return comment!.id;
    }
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    await drain();
    return { db, companyId, issueId, runs, drain, later, retry, message, task,
      /** When each run that started did so. */
      minutes: async () => (await runs()).flatMap(run => minuteOf.get(run.id) ?? []),
      count: () => consecutiveFreshContinuationCount(db, companyId, issueId, 100),
      presentation: async () => taskInterruptionPresentation(db, await task()) };
  }

  /** The most starts within any 60 minutes. */
  const busiestHour = (minutes: number[]) => Math.max(...minutes.map(from => minutes.filter(at => at >= from && at < from + 60).length));

  realProcessIt("stops after eight automatic starts in a row, at most six an hour, and a person's Retry counts from zero", async () => {
    const t = await failingTask();
    await t.later(8 * 60);
    const automatic = (await t.minutes()).slice(1);
    expect(automatic).toHaveLength(FRESH_CONTINUATION_MAX_CONSECUTIVE);
    // About four hours: the last three wait at least half an hour, one hour and two hours for the one before.
    const gaps = automatic.map((at, index) => at - (automatic[index - 1] ?? 0)).slice(-3);
    expect(gaps[0]).toBeGreaterThanOrEqual(30);
    expect(gaps[1]).toBeGreaterThanOrEqual(60);
    expect(gaps[2]).toBeGreaterThanOrEqual(120);
    expect(automatic.at(-1)).toBeGreaterThanOrEqual(3.5 * 60);
    expect(automatic.at(-1)).toBeLessThanOrEqual(5 * 60);
    expect(busiestHour(automatic)).toBeLessThanOrEqual(FRESH_CONTINUATIONS_PER_HOUR);
    expect((await t.runs()).every(run => run.status === "failed" && run.errorCode === "adapter_failed")).toBe(true);
    expect(await t.task()).toMatchObject({ status: "blocked", executionRunId: null });
    expect((await t.presentation())).toMatchObject({ canRetry: true, nextRetryAt: null });
    const open = (await t.db.select().from(issueRecoveryActions)).filter(action => ["active", "escalated"].includes(action.status));
    expect(open.map(action => action.nextAction)).toEqual([
      "Automatic recovery stopped after repeated failures without progress. Review the failure and retry when ready."]);

    // The person's Retry starts at once, and the server has its eight again.
    await t.retry();
    await t.drain();
    const afterRetry = 1 + FRESH_CONTINUATION_MAX_CONSECUTIVE + 1;
    expect((await t.runs())[afterRetry - 1]!.contextSnapshot).toMatchObject({ wakeReason: "task_retry" });
    await t.later(8 * 60);
    expect(await t.minutes()).toHaveLength(afterRetry + FRESH_CONTINUATION_MAX_CONSECUTIVE);
    expect(await t.task()).toMatchObject({ status: "blocked", executionRunId: null });
  }, 290_000);

  realProcessIt.each([
    ["while the next try is held back", 6],
    ["after the last automatic start", FRESH_CONTINUATION_MAX_CONSECUTIVE],
  ] as const)("a person's message %s starts the task at once and sets the count back", async (_when, spent) => {
    const t = await failingTask();
    await t.later(8 * 60, async () => await t.count() >= spent && (await t.runs()).every(run => !["queued", "running"].includes(run.status)));
    expect(await t.count()).toBe(spent);
    const before = (await t.minutes()).length;
    const commentId = await t.message();
    await t.drain();
    // The message's own run comes first; the server's next try may follow it at once, as after the task's first start.
    expect((await t.runs()).filter(run => run.startedAt)[before]!.contextSnapshot).toMatchObject({ wakeCommentId: commentId });
    expect(await t.count()).toBeLessThan(spent);
  }, 290_000);

  realProcessIt("the server's own Retry after a restart still goes out, and doesn't set the count back", async () => {
    const t = await failingTask();
    await t.later(60, async () => {
      const runs = await t.runs();
      return runs.length >= 5 && runs.at(-1)!.status === "failed";
    });
    const before = await t.count();
    expect(before).toBeGreaterThanOrEqual(3);
    await t.retry({ initiatedBy: "restart_recovery" });
    const repeats = async () => (await t.runs()).filter(run => run.contextSnapshot?.wakeReason === "task_retry");
    await t.later(60, async () => (await repeats()).length > 0);
    expect(await repeats()).toHaveLength(1);
    expect(await t.count()).toBeGreaterThanOrEqual(before);
    await t.later(8 * 60);
    expect(await t.count()).toBe(FRESH_CONTINUATION_MAX_CONSECUTIVE);
    // The first start and eight more. The server's own Retry carried the fresh continuation of the run it repeats, so it is one of them.
    expect(await t.runs()).toHaveLength(1 + FRESH_CONTINUATION_MAX_CONSECUTIVE);
    expect(await t.task()).toMatchObject({ status: "blocked", executionRunId: null });
  }, 290_000);

  realProcessIt("a sandbox provider that starts nothing for 90 minutes counts for nothing; the task goes on by itself afterwards", async () => {
    const t = await failingTask({ sandboxOutageMinutes: 90, agent: { adapterType: "process", adapterConfig: { command: "true" } } });
    await t.later(85);
    const during = (await t.runs()).filter(run => run.status === "failed");
    expect(during.length).toBeGreaterThan(0);
    expect(during.every(run => run.errorCode === "environment_provider_unavailable")).toBe(true);
    expect(await t.count()).toBe(0);
    expect((await t.task()).status).not.toBe("blocked");
    await t.later(3 * 60, async () => (await t.runs()).some(run => run.status === "succeeded"));
    const [first] = (await t.runs()).filter(run => run.status === "succeeded");
    expect(first).toBeDefined();
  }, 290_000);
});
