// Fork: a person writes while a turn is already broken, but before the server has noticed it: the computer is gone, and the run is
// recorded as failed only a minute later. Nobody has heard that message. It counted as older than the failure, so the held task
// stayed still until the person wrote once more.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const MINUTE = 60_000;

describe.skipIf(!support.supported)("a message written while a turn was breaking", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const companyId = randomUUID(), agentId = randomUUID(), colleagueId = randomUUID(), userId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-broken-turn-message-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Ada", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: "MBT", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values([agentId, colleagueId].map((id, index) => ({ id, companyId, name: ["Writer", "Colleague"][index]!, role: "engineer" as const, status: "idle" as const,
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} })));
  }, 60_000);
  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A turn that began eleven minutes ago and was recorded as ended one minute ago. Its files couldn't be fetched, and the tries for that are spent. */
  async function brokenTurn(end: { status: "failed" | "cancelled"; stoppedByPerson?: boolean }) {
    const issueId = randomUUID(), runId = randomUUID(), finishedAt = new Date(Date.now() - MINUTE), startedAt = new Date(finishedAt.getTime() - 10 * MINUTE);
    const errorCode = end.stoppedByPerson ? "cancelled" : "native_provider_terminal_failed";
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the months", status: "blocked", assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation", issueId, nativeIssueId: issueId, runtimeMode: "native", nativePhase: "terminal_failure",
      status: end.status, errorCode, error: errorCode, createdAt: startedAt, startedAt, finishedAt, responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_commented" },
      ...(end.stoppedByPerson ? { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId,
        cancellation: { source: "board", expected: true, recordedAt: finishedAt.toISOString(), initiator: { type: "user", id: userId } } } } : {}) });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", createdAt: startedAt, recoveryState: "blocked", failureCode: errorCode, leaseOwner: null });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved", outcome: "blocked", resolvedAt: finishedAt, ownerType: "board",
      returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`, nextAction: "The saved files could not be recovered.", maxAttempts: 3,
      createdAt: finishedAt, evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown", recordedAt: finishedAt.toISOString() } } });
    return { issueId, runId, startedAt, finishedAt };
  }
  /** The message goes through the real wake, which holds it back behind the broken turn. Only its hour is moved. */
  async function message(issueId: string, at: Date, by: "person" | "agent") {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, body: "And May, please.", createdAt: at,
      ...(by === "person" ? { authorType: "user" as const, authorUserId: userId } : { authorType: "agent" as const, authorAgentId: colleagueId }) }).returning();
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId, commentId: comment!.id, mutation: "comment" },
      requestedByActorType: by === "person" ? "user" : "agent", requestedByActorId: by === "person" ? userId : colleagueId,
      contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    const held = await db.update(agentWakeupRequests).set({ requestedAt: at }).where(and(eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).returning();
    expect(held, "the message waits").toHaveLength(1);
    return comment!.id;
  }
  async function laterRuns(issueId: string, runId: string) {
    const heartbeat = heartbeatService(db);
    await continueHeldExecutions(db); await deliverReconciledExecutions(db, heartbeat.wakeup); await heartbeat.resumeQueuedRuns(); await deliverReconciledExecutions(db, heartbeat.wakeup);
    await continueHeldExecutions(db); await deliverReconciledExecutions(db, heartbeat.wakeup);
    return (await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${runId}`))).filter(run => run.status !== "cancelled");
  }

  it.each([["before the server noticed", -30_000], ["afterwards", 10_000]])("goes on with what the person wrote %s, once", async (_when, offset) => {
    const turn = await brokenTurn({ status: "failed" });
    const comment = await message(turn.issueId, new Date(turn.finishedAt.getTime() + offset), "person");
    const runs = await laterRuns(turn.issueId, turn.runId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toContain(comment);
  }, 60_000);

  it("starts nothing for a message from before the person's own Stop", async () => {
    const turn = await brokenTurn({ status: "cancelled", stoppedByPerson: true });
    await message(turn.issueId, new Date(turn.finishedAt.getTime() - 30_000), "person");
    expect(await laterRuns(turn.issueId, turn.runId)).toEqual([]);
  }, 60_000);

  it("starts nothing for a cancelled turn and an older message, whoever cancelled it", async () => {
    const turn = await brokenTurn({ status: "cancelled" });
    await message(turn.issueId, new Date(turn.finishedAt.getTime() - 30_000), "person");
    expect(await laterRuns(turn.issueId, turn.runId)).toEqual([]);
  }, 60_000);

  it("takes another agent's message for no person's word", async () => {
    const turn = await brokenTurn({ status: "failed" });
    await message(turn.issueId, new Date(turn.finishedAt.getTime() - 30_000), "agent");
    expect(await laterRuns(turn.issueId, turn.runId)).toEqual([]);
  }, 60_000);

  it("starts nothing when nobody wrote", async () => {
    const turn = await brokenTurn({ status: "failed" });
    expect(await laterRuns(turn.issueId, turn.runId)).toEqual([]);
  }, 60_000);
});
