import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";

// A native run lost at the Runner stage upload failed before any provider turn. The sandbox refuses the
// stage upload for its first ~30-60 s while the box starts, and accepts the same upload 30-50 s later.
// Its automatic continuation must therefore wait the bounded transient retry delay, not start at once.
const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("stage-upload continuation backoff", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stage-upload-backoff-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SUB",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, activity_log,
      agent_wakeup_requests, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function failedRun(input: { issueId?: string; errorCode: string; error: string }) {
    const issueId = input.issueId ?? randomUUID();
    const runId = randomUUID();
    const finishedAt = new Date();
    let statusVersion = 4;
    if (!input.issueId) {
      await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked",
        assigneeAgentId: agentId, statusVersion, blockedTransitionAt: finishedAt });
    } else {
      const [updated] = await db.update(issues).set({ status: "blocked", statusVersion: sql`${issues.statusVersion} + 1`,
        blockedTransitionAt: finishedAt, updatedAt: finishedAt }).where(eq(issues.id, issueId))
        .returning({ statusVersion: issues.statusVersion });
      statusVersion = updated!.statusVersion;
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: input.errorCode, error: input.error,
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 70_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" }, nativePhase: "terminal_failure" });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Inspect the original failure and reconcile the previous execution.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: input.errorCode, nativeFailureBlock: { runId, statusVersion } } }).returning();
    return { issueId, runId, actionId: action!.id };
  }

  async function evidenceOf(actionId: string) {
    const [row] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.id, actionId));
    return row!.evidence as Record<string, unknown>;
  }

  // Missing retry time means the recorded continuation is due now: the base behavior this case turns red on.
  const continuationDueAt = (evidence: Record<string, unknown>, fallback: Date) => {
    const retryAt = evidence.continuationDeliveryRetryAt;
    return typeof retryAt === "string" ? new Date(retryAt) : fallback;
  };

  it("delays the first stage-upload continuation by about 30 s and the second by about 60 s", async () => {
    const first = await failedRun({ errorCode: "native_session_interrupted", error: "Boat signed upload failed" });
    const firstNow = new Date();
    const firstResult = await ensureFreshContinuation(db, { companyId, runId: first.runId, trigger: "recovery_refused", now: firstNow });
    expect(firstResult).toMatchObject({ kind: "continued", delivery: "recorded" });
    const firstEvidence = await evidenceOf(first.actionId);
    expect(firstEvidence).toMatchObject({ freshContinuation: { sourceRunId: first.runId, session: "kept" } });
    const firstDue = continuationDueAt(firstEvidence, firstNow);
    expect(firstDue.getTime() - firstNow.getTime()).toBeGreaterThanOrEqual(24_000);
    expect(firstDue.getTime() - firstNow.getTime()).toBeLessThanOrEqual(36_000);

    const secondNow = new Date(firstNow.getTime() + 1_000);
    const second = await failedRun({ issueId: first.issueId, errorCode: "native_session_interrupted", error: "Boat signed upload failed" });
    const secondResult = await ensureFreshContinuation(db, { companyId, runId: second.runId, trigger: "recovery_refused", now: secondNow });
    expect(secondResult).toMatchObject({ kind: "continued", delivery: "recorded" });
    const secondEvidence = await evidenceOf(second.actionId);
    const secondDue = continuationDueAt(secondEvidence, secondNow);
    expect(secondDue.getTime() - secondNow.getTime()).toBeGreaterThanOrEqual(48_000);
    expect(secondDue.getTime() - secondNow.getTime()).toBeLessThanOrEqual(72_000);
  }, 60_000);

  it("still continues a controller-lease loss at once", async () => {
    const control = await failedRun({ errorCode: "controller_lease_lost", error: "controller lease lost" });
    const now = new Date();
    const result = await ensureFreshContinuation(db, { companyId, runId: control.runId, trigger: "recovery_refused", now });
    expect(result).toMatchObject({ kind: "continued", delivery: "recorded" });
    const evidence = await evidenceOf(control.actionId);
    expect(evidence.continuationDeliveryRetryAt).toBeUndefined();
    expect(continuationDueAt(evidence, now).getTime()).toBeLessThanOrEqual(now.getTime());
  }, 60_000);

  it("leaves another native interruption at once", async () => {
    const control = await failedRun({ errorCode: "native_session_interrupted", error: "native_session_interrupted: Runner exited" });
    const now = new Date();
    const result = await ensureFreshContinuation(db, { companyId, runId: control.runId, trigger: "recovery_refused", now });
    expect(result).toMatchObject({ kind: "continued", delivery: "recorded" });
    const evidence = await evidenceOf(control.actionId);
    expect(evidence.continuationDeliveryRetryAt).toBeUndefined();
    expect(continuationDueAt(evidence, now).getTime()).toBeLessThanOrEqual(now.getTime());
  }, 60_000);
});
