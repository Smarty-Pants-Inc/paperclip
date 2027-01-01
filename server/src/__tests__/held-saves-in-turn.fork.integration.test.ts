// test-budget:allow-standalone-db: fork-only caught RED for the order and the budget of held continuations; the owning suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { BACKLOG_CONTINUATIONS_PER_MINUTE, continueHeldExecutions, expediteFreshContinuationChecks,
  resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Many native runs stop at once, and system recovery saves the files of each. A task goes on once its save is finished.
// Real PostgreSQL and the production pass; the passes of a case share one minute unless it says otherwise.
describe("a burst of held tasks whose files are being saved", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = randomUUID();
  let companyId = "", agentId = "", companyCount = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("held-saves-in-turn-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);
  // The pass reads every company, so a case leaves no hold behind for the next one.
  beforeEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await db.delete(issueRecoveryActions);
    companyId = randomUUID(); agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Saves", issuePrefix: `HS${String.fromCharCode(65 + companyCount++)}`, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner" });
  });

  type Save = "complete" | "running";
  /** A run that stopped `seconds` ago, and the hold for its files in the shape the stop recorded it. */
  async function heldTask(seconds: number, save: Save) {
    const issueId = randomUUID(), runId = randomUUID(), finishedAt = new Date(Date.now() - seconds * 1_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "blocked", assigneeAgentId: agentId,
      statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: "native_session_interrupted", error: "native_session_interrupted",
      startedAt: new Date(finishedAt.getTime() - 300_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 360_000),
      responsibleUserId: userId, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_continuation_requires_reconciliation" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "system", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Recovering saved work…", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion: 4 },
        workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
        systemRecovery: createSystemRecovery(runId) } });
    if (save === "complete") await finishSave(runId);
    else await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,state}', '"running"')` })
      .where(ofRun(runId));
    return runId;
  }
  const ofRun = (runId: string) => and(eq(issueRecoveryActions.companyId, companyId), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`);
  const finishSave = (runId: string) => db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{systemRecovery,state}', '"complete"') || ${JSON.stringify({ workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId,
      status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } })}::jsonb` }).where(ofRun(runId));
  /** The runs whose task goes on, in the order it was decided. */
  const continued = async () => (await db.select({ runId: sql<string>`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}'` })
    .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), sql`${issueRecoveryActions.evidence} ? 'freshContinuation'`))
    .orderBy(asc(sql`${issueRecoveryActions.resolvedAt}`))).map(row => row.runId);

  it("continues the oldest task first when only its save is finished", async () => {
    const oldest = await heldTask(500, "complete");
    for (let index = 0; index < 29; index += 1) await heldTask(100 + index * 10, "running");
    const result = await continueHeldExecutions(db, new Date());
    expect(result.continued).toBe(1);
    expect(await continued()).toEqual([oldest]);
  }, 120_000);

  it("spends nothing of the minute on saves that are still under way", async () => {
    const waiting: string[] = [];
    for (let index = 0; index < 20; index += 1) waiting.push(await heldTask(100 + index * 10, "running"));
    const now = new Date();
    for (let pass = 0; pass < 4; pass += 1) await continueHeldExecutions(db, now);
    expect(await continued()).toEqual([]);
    await finishSave(waiting[7]!);
    // Its recovery asks for the next check at once, still within the same minute.
    const [task] = await db.select({ issueId: issueRecoveryActions.sourceIssueId }).from(issueRecoveryActions).where(ofRun(waiting[7]!));
    await db.transaction(tx => expediteFreshContinuationChecks(tx as unknown as typeof db, { companyId, issueId: task!.issueId, runId: waiting[7]! }, now));
    await continueHeldExecutions(db, now);
    expect(await continued()).toEqual([waiting[7]]);
  }, 120_000);

  it("starts finished saves oldest first, and no more than the minute allows", async () => {
    const finished: string[] = [];
    for (let index = 0; index < BACKLOG_CONTINUATIONS_PER_MINUTE + 2; index += 1) finished.unshift(await heldTask(100 + index * 10, "complete"));
    const now = new Date();
    for (let pass = 0; pass < 4; pass += 1) await continueHeldExecutions(db, new Date(now.getTime() + pass));
    expect(new Set(await continued())).toEqual(new Set(finished.slice(0, BACKLOG_CONTINUATIONS_PER_MINUTE)));
    await continueHeldExecutions(db, new Date(now.getTime() + 61_000));
    expect((await continued()).length).toBe(finished.length);
  }, 120_000);
});
