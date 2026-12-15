import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A run whose process exits with an error code now settles as failed with
// Retry and gets no recovery hold. A hold an earlier release already recorded
// for such a run must still have a way forward: Paperclip continues it as
// before, and a person's saved message or Retry is not refused.
suite("a recovery hold recorded before the upgrade for a run that simply failed", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-definite-exit-hold-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "DEH",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, activity_log, agent_wakeup_requests, heartbeat_runs, issue_comments, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** The process exited 1 on its own, and the earlier release held the task for reconciliation. */
  async function heldExitFailure() {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 30_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep going", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "failed", errorCode: "adapter_failed", error: "Process exited with code 1", exitCode: 1,
      resultJson: { failureCause: "exit_code_1" },
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 61_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "adapter_failed" } });
    return { issueId, runId };
  }

  it("continues it as before, with nobody asking", async () => {
    const f = await heldExitFailure();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("continues it for the person's saved Retry", async () => {
    const f = await heldExitFailure();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "task_retry",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: f.issueId, taskRetry: { observedRunId: f.runId } } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("continues it for the person's saved message", async () => {
    const f = await heldExitFailure();
    const [message] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Please try again now." }).returning();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: withQueuedCommentIdsInWakePayload({ issueId: f.issueId, commentId: message!.id }, [message!.id]) });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);
});
