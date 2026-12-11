// Repro: a short agent pause turns a committed native monitor wait into a
// board-owned stranded escalation, and resuming the agent does not undo it.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, applyPendingMigrations, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns,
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

  // A standard task whose native run set a monitor and finished "yielded / monitor",
  // finalized through the real finalizer while it still owns execution.
  async function monitorWaitingTask(nextCheckInMs = 3_600_000) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause repro", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Waiting on a monitor", status: "in_progress", assigneeAgentId: agentId });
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

  it("control: an active agent's monitor wait is left alone", async () => {
    const f = await monitorWaitingTask();
    const decisions = await db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, f.runId));
    expect(decisions.at(-1)?.reason).toBe("scheduled_monitor_waiting");
    const r = await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: f.companyId });
    console.log("[repro] control (active agent):", JSON.stringify({ escalated: r.escalated, skipped: r.skipped }));
    expect(r.escalated).toBe(0);
    expect((await f.readIssue()).status).toBe("in_progress");
  });

  it("a pause of seconds blocks the task on a board action; resume does not bring it back; the monitor is skipped", async () => {
    const f = await monitorWaitingTask(2_000);
    const decisions = await db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, f.runId));
    expect(decisions.at(-1)?.reason).toBe("scheduled_monitor_waiting");
    const before = await f.readIssue();
    console.log("[repro] before pause:", JSON.stringify({ status: before.status, monitorNextCheckAt: before.monitorNextCheckAt, executionRunId: before.executionRunId }));

    await pause(f.agentId);
    const heartbeat = heartbeatService(db);
    const r1 = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    const afterPause = await f.readIssue();
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    console.log("[repro] after pause sweep:", JSON.stringify({ escalated: r1.escalated, status: afterPause.status,
      actions: actions.map(a => ({ kind: a.kind, cause: a.cause, ownerType: a.ownerType, status: a.status, nextAction: a.nextAction })) }));

    await resume(f.agentId);
    const r2 = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    await new Promise(resolve => setTimeout(resolve, 2_500));
    const m = await heartbeat.tickIssueMonitors(new Date());
    const afterResume = await f.readIssue();
    const actionsAfter = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    console.log("[repro] after resume sweep + due monitor tick:", JSON.stringify({ sweep: { escalated: r2.escalated, skipped: r2.skipped },
      monitorTick: m, status: afterResume.status, monitorNextCheckAt: afterResume.monitorNextCheckAt,
      activeActions: actionsAfter.filter(a => a.status === "active").length }));

    // The fault as seen in production records:
    expect(r1.escalated).toBe(1);
    expect(afterPause.status).toBe("blocked");
    expect(actions).toEqual([expect.objectContaining({ cause: "stranded_assigned_issue", ownerType: "board", status: "active" })]);
    expect(afterResume.status).toBe("blocked");
    expect(actionsAfter.filter(a => a.status === "active")).toHaveLength(1);
    expect(m.triggered).toBe(0);
  });
});
