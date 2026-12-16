// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream fresh-continuation-fallback suite so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { adoptFreshIsolation, ensureFreshContinuation, hasPendingFreshIsolation, readFreshContinuationReadiness } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { instanceSettingsService } from "./instance-settings.js";
import { readFreshWorkspaceReadiness } from "./fresh-workspace-continuation.js";
import { createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "./system-recovery-state.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

type Seed = { runtime: "native"; errorCode: string };

suite("fresh-continuation fallback, a run a person stopped", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-fresh-continuation-person-stop-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "FCP",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A run that ended without finishing, with an active hold, in the shape the release leaves it. */
  async function unfinishedRun(seed: Seed) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: issueId, runtimeMode: seed.runtime, status: "failed", errorCode: seed.errorCode, error: seed.errorCode,
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" }, nativePhase: "terminal_failure" });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: seed.errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    return { issueId, runId, actionId: action!.id };
  }

  const successors = async (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));

  // A Stop a person asked for is never replayed, and it never strands the task: a person's own Retry that saved once more and was refused
  // again restores the last saved files and starts no turn; a person's undelivered message continues through normal admission.
  describe("a run a person stopped", () => {
    const stoppedResult = { personStop: { requestedAt: new Date(Date.now() - 90_000).toISOString() } };

    it("waits for the person when nothing new has been asked", async () => {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
      await db.update(heartbeatRuns).set({ resultJson: stoppedResult }).where(eq(heartbeatRuns.id, f.runId));
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "person_owned", reason: "stopped_on_request" });
      expect(await successors(f.runId)).toHaveLength(0);
    }, 60_000);

    it("continues with the person's undelivered message, never with a recorded continuation of the stopped turn", async () => {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
      await db.update(heartbeatRuns).set({ resultJson: stoppedResult }).where(eq(heartbeatRuns.id, f.runId));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "Actually, do it this way" } as typeof issueComments.$inferInsert).returning();
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id] } },
      } as typeof agentWakeupRequests.$inferInsert);
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "continued", delivery: "saved_input" });
    }, 60_000);

    it("keeps the person's message saved_input under a fresh isolated workspace, never the Git-state restore wait", async () => {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
      await db.update(heartbeatRuns).set({ resultJson: { ...stoppedResult,
        workspaceProviderFailure: { kind: "provider", reason: "binding_mismatch", retryable: false } } }).where(eq(heartbeatRuns.id, f.runId));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "Actually, do it this way" } as typeof issueComments.$inferInsert).returning();
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id] } },
      } as typeof agentWakeupRequests.$inferInsert);
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "continued", delivery: "saved_input" });
      // The message's run must prepare a NEW workspace: the deferred wake carries the isolation record, which proves the source's directory is not reused.
      const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.status, "deferred_issue_execution"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
      const carried = (wake!.payload as { _paperclipWakeContext?: { freshContinuationIsolation?: string } })._paperclipWakeContext?.freshContinuationIsolation;
      expect(typeof carried).toBe("string");
      expect(await readFreshContinuationReadiness(db, { id: "", companyId, contextSnapshot: { freshContinuationIsolation: carried } }, f.issueId))
        .toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: f.runId });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.executionWorkspaceId).toBeNull();
      // And the run the real queue starts for it carries that isolation into its own context.
      const heartbeat = heartbeatService(db);
      const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
      await heartbeat.resumeQueuedRuns();
      const started = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
      for (const run of started) expect((run.contextSnapshot as Record<string, unknown>).freshContinuationIsolation).toBe(carried);
      const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect(holds.some(hold => JSON.stringify(hold.evidence).includes("gitStateRestored") || /Retry restored the last saved files/.test(hold.nextAction ?? ""))).toBe(false);
    }, 60_000);

    // The decision cannot name the run that will consume the saved message: another comment can adopt it, or a rebuilt wake can lose its context.
    // The run that actually takes it claims it, once; the decision stays pending if that run is cancelled before it starts.
    async function stoppedWithSavedMessage() {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
      await db.update(heartbeatRuns).set({ resultJson: { ...stoppedResult,
        workspaceProviderFailure: { kind: "provider", reason: "binding_mismatch", retryable: false } } }).where(eq(heartbeatRuns.id, f.runId));
      const [first] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "Actually, do it this way" } as typeof issueComments.$inferInsert).returning();
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentIds: [first!.id] } },
      } as typeof agentWakeupRequests.$inferInsert);
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "continued", delivery: "saved_input" });
      const [record] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}' = 'fresh_isolated_workspace'`));
      return { f, recordId: record!.id };
    }
    const evidenceOf = async (id: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!.evidence;

    it("claims the isolation decision once, by the run that adopts it, even when another comment adopts the saved message", async () => {
      const { f, recordId } = await stoppedWithSavedMessage();
      const [otherAgent] = await db.insert(agents).values({ companyId, name: "Other", role: "engineer", status: "idle",
        adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
      expect(await hasPendingFreshIsolation(db, { companyId, issueId: f.issueId, agentId })).toBe(true);
      // Another agent's run on the task never takes it.
      expect(await hasPendingFreshIsolation(db, { companyId, issueId: f.issueId, agentId: otherAgent!.id })).toBe(false);

      // A second, non-chat comment arrives before the saved message is promoted and starts the run that takes both.
      const [second] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "And one more thing" } as typeof issueComments.$inferInsert).returning();
      const heartbeat = heartbeatService(db);
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: second!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: second!.id, wakeCommentId: second!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await heartbeat.resumeQueuedRuns();
      const created = (await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`)))
        .sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime());
      expect(created.length).toBeGreaterThan(0);
      // The run that took the message carries the decision and holds the claim; nothing is pending any more.
      expect((created[0]!.contextSnapshot as Record<string, unknown>).freshContinuationIsolation).toBe(recordId);
      expect((await evidenceOf(recordId)).isolationRunId).toBe(created[0]!.id);
      expect(await hasPendingFreshIsolation(db, { companyId, issueId: f.issueId, agentId })).toBe(false);
      expect(await readFreshWorkspaceReadiness(db, created[0]!)).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: f.runId });

      // A later run, even one still carrying the marker, is not a second clean root: it continues in the first run's workspace.
      const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId, status: "queued",
        contextSnapshot: { issueId: f.issueId, freshContinuationIsolation: recordId } }).returning();
      expect(await adoptFreshIsolation(db, { companyId, issueId: f.issueId, agentId, runId: later!.id })).toBeNull();
      expect(((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, later!.id)))[0]!.contextSnapshot as Record<string, unknown>).freshContinuationIsolation).toBeUndefined();
    }, 90_000);

    // A rebuilt wake (a queued Send) loses the marker; with isolated workspaces on, a projectless task whose binding the fallback cleared would be
    // refused as an unrunnable worktree unless the preflight knows the run adopts the decision.
    it("admits a rebuilt wake for the saved message under isolated workspaces instead of blocking the task", async () => {
      const settings = instanceSettingsService(db), previous = await settings.getExperimental();
      await settings.updateExperimental({ enableIsolatedWorkspaces: true });
      try {
        const { f, recordId } = await stoppedWithSavedMessage();
        await db.update(issues).set({ executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "git_worktree" } },
          executionWorkspacePreference: "reuse_existing", executionWorkspaceId: null, projectId: null, status: "todo" }).where(eq(issues.id, f.issueId));
        const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
          authorUserId: userId, body: "A rebuilt wake" } as typeof issueComments.$inferInsert).returning();
        const heartbeat = heartbeatService(db);
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
          contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
        await heartbeat.resumeQueuedRuns();
        const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
        expect(task!.status).not.toBe("blocked");
        const created = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
        expect(created.some(run => (run.contextSnapshot as Record<string, unknown>).freshContinuationIsolation === recordId)).toBe(true);
      } finally { await settings.updateExperimental(previous); }
    }, 90_000);

    it("keeps the requirement when the run that claimed it is cancelled before it started", async () => {
      const { f, recordId } = await stoppedWithSavedMessage();
      const [claimer] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId, status: "queued",
        contextSnapshot: { issueId: f.issueId } }).returning();
      expect(await adoptFreshIsolation(db, { companyId, issueId: f.issueId, agentId, runId: claimer!.id })).toBe(recordId);
      expect(await hasPendingFreshIsolation(db, { companyId, issueId: f.issueId, agentId })).toBe(false);
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, claimer!.id));
      // It never started, so no safe binding exists yet: the next run takes the decision.
      expect(await hasPendingFreshIsolation(db, { companyId, issueId: f.issueId, agentId })).toBe(true);
      const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId, status: "queued",
        contextSnapshot: { issueId: f.issueId } }).returning();
      expect(await adoptFreshIsolation(db, { companyId, issueId: f.issueId, agentId, runId: next!.id })).toBe(recordId);
    }, 90_000);

    it("restores the last saved files for the person's own Retry whose save was refused again, and starts no turn", async () => {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
      await db.update(heartbeatRuns).set({ resultJson: stoppedResult }).where(eq(heartbeatRuns.id, f.runId));
      const [retry] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "task_retry",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId, taskRetry: { sourceRunId: f.runId } } } as typeof agentWakeupRequests.$inferInsert).returning();
      // The save ran once for the person's Retry and was refused again: a Git operation was still in progress.
      const state = failSystemRecovery(reserveSystemRecoveryAttempt(createSystemRecovery(f.runId, retry!.id))!,
        new SystemRecoveryFailure("export_interrupted", "user_action_required"), { cause: { label: "git_operation_in_progress", code: null, status: null } });
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
      await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, systemRecovery: state } }).where(eq(issueRecoveryActions.id, f.actionId!));
      const result = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
      expect(result).toMatchObject({ kind: "continued", delivery: "restore_only" });
      expect(await successors(f.runId)).toHaveLength(0);
    }, 60_000);
  });

});
