// A person's short pause of an agent whose native run committed a monitor wait
// (the real finalizer's `scheduled_monitor_waiting`): the task keeps waiting,
// a check that falls due during the pause is held, and it fires after resume.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb, applyPendingMigrations, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns,
  issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { heartbeatService } from "../heartbeat.js";

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_PAUSED_MONITOR_REPRO_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("paused agent over a committed native monitor wait", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    if (external) await applyPendingMigrations(external);
    else temporary = await startEmbeddedPostgresTestDatabase("paused-monitor-repro-");
    db = createDb(external ?? temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  // A due check wakes its agent and starts a run in the background. Let that run's
  // writes finish before the next truncate or the database closes.
  afterEach(async () => { await heartbeatService(db).drainActiveRunExecutions(); });

  // A standard task whose native run set a monitor and finished "yielded / monitor",
  // finalized through the real finalizer while it still owns execution.
  async function monitorWaitingTask(nextCheckInMs = 3_600_000) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID();
    const userId = `pause-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Pause fixture", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Waiting on a monitor", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const nextCheckAt = new Date(Date.now() + nextCheckInMs).toISOString();
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
      idempotencyKey: "repro-monitor", monitor: { nextCheckAt, notes: "Check later." },
    } });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const result = { result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded",
      summary: "Wait for the check.", completionClaim: { contractRevision: "test", objectiveSatisfied: false,
        criteria: [], remainingWork: [{ description: "Check again", blocksCompletion: true }] },
      continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "provider-selected" },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" } };
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), schemaStatus: "accepted", resultJson: result });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const readIssue = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    return { companyId, agentId, issueId, runId, readIssue };
  }

  const pause = (agentId: string) => db.update(agents).set({ status: "paused", lifecycleHolds: ["manual"] }).where(eq(agents.id, agentId));
  const resume = (agentId: string) => db.update(agents).set({ status: "active", lifecycleHolds: [] }).where(eq(agents.id, agentId));

  const monitorActivity = async (issueId: string) => {
    const rows = await db.execute(sql`select action, details->>'reason' as reason from activity_log
      where entity_id = ${issueId} and action like 'issue.monitor%' order by created_at`);
    return ((rows as { rows?: unknown[] }).rows ?? (rows as unknown as unknown[])) as { action: string; reason: string | null }[];
  };

  it("control: with no pause the due check fires", async () => {
    const f = await monitorWaitingTask(1_000);
    const m = await heartbeatService(db).tickIssueMonitors(new Date(Date.now() + 5_000));
    expect(m.triggered).toBe(1);
  });

  it("a short pause leaves the waiting task in progress, holds the due check, and the check fires after resume", async () => {
    const f = await monitorWaitingTask(2_000);
    const decisions = await db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, f.runId));
    expect(decisions.at(-1)?.reason).toBe("scheduled_monitor_waiting");
    const heartbeat = heartbeatService(db);

    await pause(f.agentId);
    const r1 = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect(r1.escalated).toBe(0);
    expect((await f.readIssue()).status).toBe("in_progress");
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toEqual([]);

    // The check falls due while the agent is still paused: it is held, not cleared.
    // Ticks run at a time after the due time instead of waiting on the real clock.
    const whilePaused = await heartbeat.tickIssueMonitors(new Date(Date.now() + 5_000));
    expect(whilePaused.triggered).toBe(0);
    expect((await f.readIssue()).monitorNextCheckAt).not.toBeNull();
    expect((await monitorActivity(f.issueId)).map(r => r.action)).not.toContain("issue.monitor_skipped");

    await resume(f.agentId);
    const r2 = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect(r2.escalated).toBe(0);
    const afterResume = await heartbeat.tickIssueMonitors(new Date(Date.now() + 6_000));
    expect(afterResume.triggered).toBe(1);
    expect((await f.readIssue()).status).toBe("in_progress");
    expect((await monitorActivity(f.issueId)).map(r => r.action)).toContain("issue.monitor_triggered");
  });

  it("a task in review: a check due during a short pause is held and fires after resume", async () => {
    const f = await monitorWaitingTask(2_000);
    await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    const heartbeat = heartbeatService(db);

    await pause(f.agentId);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    const whilePaused = await heartbeat.tickIssueMonitors(new Date(Date.now() + 5_000));
    expect(whilePaused.triggered).toBe(0);
    expect((await f.readIssue()).monitorNextCheckAt).not.toBeNull();
    expect((await monitorActivity(f.issueId)).map(r => r.action)).not.toContain("issue.monitor_skipped");

    await resume(f.agentId);
    const afterResume = await heartbeat.tickIssueMonitors(new Date(Date.now() + 6_000));
    expect(afterResume.triggered).toBe(1);
    expect((await f.readIssue()).status).toBe("in_review");
    expect((await monitorActivity(f.issueId)).map(r => r.action)).toContain("issue.monitor_triggered");
  });
});
