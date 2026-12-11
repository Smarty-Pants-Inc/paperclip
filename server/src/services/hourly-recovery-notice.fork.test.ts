import { agents, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
  type EmbeddedPostgresTestDatabase,
} from "../__tests__/helpers/embedded-postgres.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { executionControlSchedule } from "./execution-control-work.js";
import {
  nextFreshContinuationCheckAt,
  recordFreshContinuationCheck,
  runsAwaitingSystemContinuation,
} from "./fresh-continuation-fallback.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "./workspace-restore-recovery-state.js";

const support = await getEmbeddedPostgresTestSupport({ localOnly: true });
(support.supported ? describe : describe.skip)("hourly recovery notice", () => {
  let database: EmbeddedPostgresTestDatabase | undefined;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-hourly-recovery-notice-", { localOnly: true });
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    try {
      await db?.$client.end();
    } finally {
      await database?.cleanup();
    }
  });

  it("shows the observed run's hourly backoff deadline without lifting the restore hold", async () => {
    const now = new Date();
    const finishedAt = new Date(now.getTime() - 60_000);
    const startedAt = new Date(finishedAt.getTime() - 60_000);
    const cause = "native_continuation_requires_reconciliation";
    const [company] = await db.insert(companies).values({ name: "Hourly recovery", issuePrefix: "HRN" }).returning({ id: companies.id });
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "paperclip_runner" }).returning({ id: agents.id });
    const [issue] = await db.insert(issues).values({
      companyId,
      assigneeAgentId: agent.id,
      title: "Continue from saved work",
      status: "blocked",
      statusVersion: 4,
      blockedTransitionAt: finishedAt,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId,
      agentId: agent.id,
      issueId: issue.id,
      nativeIssueId: issue.id,
      runtimeMode: "native",
      nativePhase: "terminal_failure",
      invocationSource: "assignment",
      status: "failed",
      errorCode: "setup_failed",
      contextSnapshot: { issueId: issue.id, wakeReason: "issue_assigned" },
      createdAt: startedAt,
      startedAt,
      finishedAt,
    }).returning({ id: heartbeatRuns.id });
    await db.insert(nativeRunFinalizations).values({
      companyId, issueId: issue.id, runId: run.id, phase: "terminal_failure", recoveryState: "blocked", failureCode: cause,
    });
    const [hold] = await db.insert(issueRecoveryActions).values({
      companyId,
      sourceIssueId: issue.id,
      kind: "active_run_watchdog",
      status: "resolved",
      outcome: "blocked",
      ownerType: "system",
      cause,
      fingerprint: `native-continuation:${run.id}`,
      nextAction: "Continue from saved work",
      createdAt: finishedAt,
      resolvedAt: finishedAt,
      evidence: {
        runId: run.id,
        nativeFailureBlock: { runId: run.id, statusVersion: issue.statusVersion },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: run.id, replay: "blocked", actionOutcome: "unknown" },
        workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [] },
        systemRecovery: { ...createSystemRecovery(run.id), state: "complete", phase: "reconcile_effects" },
      },
    }).returning({ id: issueRecoveryActions.id });

    const awaitingContinuation = () => runsAwaitingSystemContinuation(db, companyId, [issue.id], [run.id]);
    expect(await awaitingContinuation()).toEqual(new Set([`${issue.id}:${run.id}`]));
    const unmarked = await taskInterruptionPresentation(db, issue);
    expect(unmarked).toMatchObject({ responsibility: "system", state: "working", canRetry: false, nextRetryAt: null });
    expect(unmarked?.retryScheduledReason).toBeUndefined();

    const retryAt = new Date(now.getTime() + 30 * 60_000);
    await recordFreshContinuationCheck(db, { companyId, actionId: hold.id }, { kind: "backoff", retryAt }, now);
    expect(await awaitingContinuation()).toEqual(new Set());
    expect(await nextFreshContinuationCheckAt(db)).toBe(retryAt.getTime());
    expect(await executionControlSchedule(db).disposition()).toBe(retryAt.getTime());
    expect(await getExecutionBlocker(db, companyId, issue.id)).toMatchObject({
      recoveryActionId: hold.id, runId: run.id, workspaceRepairRequired: true, canRetry: false,
    });
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({
      responsibility: "system",
      state: "retry_scheduled",
      canRetry: false,
      nextRetryAt: retryAt.toISOString(),
      retryScheduledReason: "hourly_backoff",
      observedRunId: run.id,
      observedRunStatus: "failed",
      sourceRunIds: [run.id],
    });
  });
});
