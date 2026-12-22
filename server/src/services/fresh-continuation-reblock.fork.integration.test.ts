import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";
import { issueService } from "./issues.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const descriptor = { owner: "board" as const, action: "Wait for sign-off" };
const stages = ["before delivery", "queued", "before checkout", "before dispatch"] as const;

suite("a board re-block stops a pending fresh continuation", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-fresh-reblock-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "FRB",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('continuation-proof')"], cwd: process.cwd(), timeoutSec: 20 },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases,
      execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seedUnfinishedRun() {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "failed", errorCode: "controller_lease_lost", error: "Legacy controller lease lost",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt,
      createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "controller_lease_lost", nativeFailureBlock: { runId, statusVersion: 4 } },
    }).returning();
    return { issueId, runId, actionId: action!.id };
  }

  const task = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const runsOf = async (issueId: string) => db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    sql`${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
  ));

  async function releaseFreshContinuation(seed: Awaited<ReturnType<typeof seedUnfinishedRun>>) {
    expect(await ensureFreshContinuation(db, { companyId, runId: seed.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued" });
    expect(await task(seed.issueId)).toMatchObject({ status: "todo", unblockDescriptor: null });
  }

  async function deliverQueuedContinuation() {
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }

  async function blockTask(issueId: string) {
    await issueService(db).update(issueId, { status: "blocked", unblockDescriptor: descriptor, actorUserId: userId });
  }

  it.each(stages)("a board re-block %s leaves the task blocked and never launches the queued continuation run", async stage => {
    const seed = await seedUnfinishedRun();
    await releaseFreshContinuation(seed);
    let changed = false;
    if (stage === "before delivery") { await blockTask(seed.issueId); changed = true; }
    else await deliverQueuedContinuation();
    if (stage === "queued") { await blockTask(seed.issueId); changed = true; }
    if (stage !== "before delivery") {
      expect(await task(seed.issueId)).toMatchObject(stage === "queued"
        ? { status: "blocked", unblockDescriptor: descriptor }
        : { status: "todo", unblockDescriptor: null });
    }
    if (stage === "before delivery") await deliverQueuedContinuation();
    const worker = heartbeatService(db, {
      beforeRunAttempt: async () => {
        if (stage === "before checkout" && !changed) { await blockTask(seed.issueId); changed = true; }
      },
      beforeResolvedInteractionContinuationDispatchCheck: async () => {
        if (stage === "before dispatch" && !changed) { await blockTask(seed.issueId); changed = true; }
      },
    });
    resetProcessRunAdmissionForTests();
    try {
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally {
      closeProcessRunAdmission();
    }
    expect.soft(changed).toBe(true);
    expect(await task(seed.issueId)).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
    const attempts = (await runsOf(seed.issueId)).filter(run => run.id !== seed.runId);
    expect(attempts.filter(run => run.status !== "cancelled")).toEqual([]);
  }, 60_000);

  it("without a re-block the fresh continuation still runs and checks out as before", async () => {
    const seed = await seedUnfinishedRun();
    await releaseFreshContinuation(seed);
    await deliverQueuedContinuation();
    expect(await task(seed.issueId)).toMatchObject({ status: "todo", unblockDescriptor: null });
    const worker = heartbeatService(db);
    resetProcessRunAdmissionForTests();
    try {
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally {
      closeProcessRunAdmission();
    }
    const attempts = (await runsOf(seed.issueId)).filter(run => run.id !== seed.runId);
    const continuation = attempts.filter(run => run.contextSnapshot?.wakeReason === "issue_recovery_action_restored");
    expect(continuation).toHaveLength(1);
    expect(continuation[0]).toMatchObject({ status: "succeeded" });
    expect(await task(seed.issueId)).toMatchObject({ status: "in_progress", unblockDescriptor: null });
  }, 60_000);

  it("a board-held recovery action refuses the continuation stamp that released it", async () => {
    const seed = await seedUnfinishedRun();
    await releaseFreshContinuation(seed);
    await deliverQueuedContinuation();
    // The action is handed to the board (for example a provider-switch hold) while the
    // task still carries the exact status decision the continuation stamp recorded.
    await db.update(issueRecoveryActions).set({ ownerType: "board", status: "active", outcome: null, resolvedAt: null })
      .where(eq(issueRecoveryActions.id, seed.actionId));
    const worker = heartbeatService(db);
    resetProcessRunAdmissionForTests();
    try {
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally {
      closeProcessRunAdmission();
    }
    expect(await task(seed.issueId)).toMatchObject({ status: "todo", unblockDescriptor: null });
    const attempts = (await runsOf(seed.issueId)).filter(run => run.id !== seed.runId);
    expect(attempts.filter(run => run.status !== "cancelled")).toEqual([]);
  }, 60_000);
});
