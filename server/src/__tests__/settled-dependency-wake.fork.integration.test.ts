import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { setupDeferredReceiptSuite } from "./helpers/deferred-execution-receipt-harness.js";

describe("a dependency wake saved behind a native recovery hold", () => {
  const ctx = setupDeferredReceiptSuite();
  // Observe the exact queue handoff, without starting unrelated follow-up turns.
  beforeAll(() => closeProcessRunAdmission());
  afterAll(() => resetProcessRunAdmissionForTests());

  async function seed(options: { missing?: boolean; active?: "scheduled" | "complete"; person?: boolean } = {}) {
    const { companyId, issue, source, agent, actorId } = await ctx.fixture();
    const { db } = ctx;
    const issueId = issue.id, runId = source.id, agentId = agent.id;
    const startedAt = new Date(Date.now() - 60_000);
    await db.update(heartbeatRuns).set({ status: "queued", errorCode: null, resultJson: null,
      createdAt: startedAt, finishedAt: null }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "in_progress", executionRunId: runId }).where(eq(issues.id, issueId));
    const [blocker] = await db.insert(issues).values({ companyId, title: "Completed dependency", status: "done", completedAt: new Date() }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
    if (!options.person) {
      // The run owns the task before its release creates a hold. No hold id exists to save on this wake.
      await ctx.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
        allowRunCoalescing: false, requestedByActorType: "system", payload: { issueId, resolvedBlockerIssueId: blocker.id },
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker.id } });
    }
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    // Use the receipt's PostgreSQL clock, not the harness's simulated timer.
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, runtimeModeResolvedAt: startedAt,
      status: options.missing ? "cancelled" : "failed", errorCode: options.missing ? "cancelled" : "adapter_failed",
      startedAt, finishedAt: sql`clock_timestamp()` }).where(eq(heartbeatRuns.id, runId));
    const cause = "native_continuation_requires_reconciliation";
    if (!options.missing) await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId,
      phase: "terminal_failure", failureCode: cause, recoveryState: "blocked" });
    const systemRecovery = options.active === "scheduled" ? { ...createSystemRecovery(runId), nextAttemptAt: Date.now() + 60_000 }
      : { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects", attempts: 1 };
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: options.active ? "active" : "resolved", ownerType: "system", returnOwnerAgentId: agentId, cause,
      fingerprint: `native-continuation:${runId}`, nextAction: "Recover the stopped run.",
      ...(!options.active ? { outcome: "restored", resolvedAt: new Date() } : {}), evidence: { runId, systemRecovery },
    }).returning();
    if (options.person) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: actorId, body: "Continue the report." }).returning();
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: actorId, status: "deferred_issue_execution", payload: { issueId, commentId: comment.id,
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] },
          executionWait: { reason: "execution_recovery", recoveryActionId: hold.id } } });
    }
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    if (!options.person) {
      expect(wake.payload?._paperclipWakeContext).toMatchObject({ wakeReason: "issue_blockers_resolved" });
      expect(wake.payload?.executionWait).toBeUndefined();
    }
    const pass = () => ctx.heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id, onError: error => { throw error; } });
    const runs = () => db.select({ wake: heartbeatRuns.wakeupRequestId, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0];
    return { companyId, issueId, runId, wake, hold, runs, pass, receipt };
  }

  it.each(["terminal failure", "missing finalization"])("promotes once after a resolved hold: %s", async scenario => {
    const f = await seed({ missing: scenario === "missing finalization" });
    expect(await getExecutionBlocker(ctx.db, f.companyId, f.issueId)).toBeNull();
    await Promise.all([f.pass(), f.pass()]);
    await f.pass();
    expect(await f.runs()).toMatchObject([{ wake: f.wake.id, status: "queued", context: { wakeReason: "issue_blockers_resolved" } }]);
    expect((await f.receipt()).runId).not.toBeNull();
  });

  it.each(["scheduled", "complete"] as const)("keeps an active reconciliation hold in charge when its file save is %s", async active => {
    const f = await seed({ active });
    expect((await getExecutionBlocker(ctx.db, f.companyId, f.issueId))?.recoveryActionId).toBe(f.hold.id);
    await f.pass();
    expect(await f.runs()).toEqual([]);
    expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it.each(["Stop", "different run", "earlier receipt", "unfinished", "cleanup"])("keeps a wake parked: %s", async reason => {
    const f = await seed();
    if (reason === "Stop") await ctx.db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: "board" } } }).where(eq(heartbeatRuns.id, f.runId));
    if (reason === "different run") await ctx.db.update(issueRecoveryActions).set({ evidence: { runId: f.wake.id } }).where(eq(issueRecoveryActions.id, f.hold.id));
    if (reason === "earlier receipt") await ctx.db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.id, f.wake.id));
    if (reason === "unfinished") await ctx.db.update(nativeRunFinalizations).set({ phase: "retryable_failure" }).where(eq(nativeRunFinalizations.runId, f.runId));
    if (reason === "cleanup") await ctx.db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.runId, provider: "local", status: "active" });
    await f.pass();
    expect(await f.runs()).toEqual([]);
    expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it.each(["done", "cancelled"])("does not start a task closed as %s", async status => {
    const f = await seed();
    await ctx.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    await f.pass();
    expect(await f.runs()).toEqual([]);
  });

  it("leaves a person's saved comment to the resolved-hold resumer", async () => {
    const f = await seed({ person: true });
    await f.pass();
    await f.pass();
    expect(await f.runs()).toMatchObject([{ context: { wakeCommentId: f.wake.payload?.commentId } }]);
    expect((await f.receipt()).status).not.toBe("deferred_issue_execution");
  });
});
