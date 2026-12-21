// test-budget:allow-standalone-db: the lock ordering probe installs a trigger in its own disposable database.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { boardRecoveryApp, db, fixtureCompanyIds, useWorkspaceRecoveryFixture } from "../services/__tests__/workspace-recovery-fixture.js";
import { heartbeatService } from "../services/heartbeat.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../services/issue-queued-comment-queue.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";

const descriptor = { owner: "board", action: "Wait for board sign-off." };

async function block(issueId: string) {
  await request(boardRecoveryApp({ userId: "board", source: "local_implicit" }))
    .patch(`/api/issues/${issueId}`).send({ status: "blocked", unblockDescriptor: descriptor }).expect(200);
}

// Hold the real admission immediately after its task UPDATE. A competing board
// PATCH must wait for that transaction, not become part of its saved decision.
async function blockDuringLift(issueId: string, resume: () => Promise<unknown>) {
  await db.execute(sql`create function pause_lift() returns trigger language plpgsql as $$begin
    perform pg_advisory_xact_lock(671205); return new; end$$`);
  await db.execute(sql`create trigger pause_lift after update of status on issues for each row
    when (old.status = 'blocked' and new.status = 'todo') execute function pause_lift()`);
  let admission: Promise<unknown> | undefined;
  let patch: Promise<void> | undefined;
  try {
    await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(671205)`);
      const blockedBy = async (pid?: number) => (await tx.execute<{ pid: number }>(sql`
        select pid from pg_locks where not granted
          and coalesce(${pid ?? null}::int, pg_backend_pid()) = any(pg_blocking_pids(pid)) limit 1`))[0]?.pid;
      admission = resume();
      await expect.poll(() => blockedBy(), { timeout: 5000 }).toBeDefined();
      const writer = await blockedBy();
      if (!writer) throw new Error("Admission did not hold the task lock");
      patch = block(issueId);
      await expect.poll(() => blockedBy(writer), { timeout: 5000 }).toBeDefined();
    });
  } finally {
    try {
      await Promise.all([admission, patch]);
    } finally {
      await db.execute(sql`drop trigger pause_lift on issues`);
      await db.execute(sql`drop function pause_lift()`);
    }
  }
}

describe("an explicit continuation carrying saved comments after a recovery-owned block is lifted", () => {
  useWorkspaceRecoveryFixture(new Map());

  async function occurrence(reblock: "none" | "after" | "during") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const sourceRunId = randomUUID(), actionId = randomUUID(), wakeId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Lift", defaultResponsibleUserId: "board", issuePrefix: `L${companyId.slice(0, 6)}` });
    fixtureCompanyIds.add(companyId);
    await db.insert(authUsers).values({ id: "board", name: "Board", email: "board@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, assigneeAgentId: agentId, status: "blocked",
      title: "Continue saved work", blockedTransitionAt: new Date() }).returning();
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", processPid: 999999999, contextSnapshot: { issueId },
      finishedAt: new Date(Date.now() - 60_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceRunId,
      phase: "terminal_failure", attempt: 3, failureDetail: { replacementDenied: "uncertain_external_action" } });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause: "uncertain_external_action", fingerprint: sourceRunId,
      status: "resolved", outcome: "blocked", nextAction: "Automatic recovery stopped.",
      evidence: { runId: sourceRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" },
        nativeFailureBlock: { runId: sourceRunId, statusVersion: issue!.statusVersion } } });
    const now = Date.now();
    const first = (await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Please continue from the saved work.", createdAt: new Date(now - 2000) }).returning())[0]!;
    const second = (await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Also keep the existing draft.", createdAt: new Date(now - 1000) }).returning())[0]!;
    const ids = [first.id, second.id];
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: "board", requestedAt: new Date(now - 500),
      updatedAt: new Date(0), payload: {
        issueId, commentId: second.id, mutation: "comment", resumeIntent: true, followUpRequested: true,
        executionWait: { reason: "controller_settling", message: "Waiting for the previous run to finish recovery.",
          recoveryActionId: actionId },
        _paperclipWakeContext: { source: "issue.comment", issueId, taskId: issueId, commentId: second.id,
          wakeCommentId: second.id, wakeCommentIds: ids, wakeReason: "issue_commented",
          resumeIntent: true, followUpRequested: true },
      } });
    // Occupy the agent's only slot so admission queues the continuation without starting it.
    const [occupier] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running",
      invocationSource: "assignment", startedAt: new Date() }).returning();

    const resume = () => heartbeatService(db).resumeExecutionWaitComments({ companyId, onError: error => { throw error; } });
    if (reblock === "during") await blockDuringLift(issueId, resume);
    else {
      await Promise.all([resume(), resume()]);
      const [lifted] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(lifted).toMatchObject({ status: "todo", statusVersion: issue!.statusVersion + 1 });
      if (reblock === "after") await block(issueId);
    }
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);

    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, occupier!.id));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('continuation-ran')"] } })
      .where(eq(agents.id, agentId));
    const worker = heartbeatService(db);
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();

    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    const task = (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)).orderBy(asc(agentWakeupRequests.requestedAt));
    const continuationRuns = runs.filter(row => row.contextSnapshot?.previousRunId === sourceRunId);
    const startedContinuations = continuationRuns.filter(row => row.startedAt);
    const savedIds = new Set(ids);
    const savedRunStarts = runs.filter(row => row.startedAt && row.id !== sourceRunId &&
      queuedCommentIdsFromRunContext(row.contextSnapshot).some(id => savedIds.has(id)));
    const savedWakes = wakes.filter(w => queuedCommentIdsFromWakePayload(w.payload).some(id => savedIds.has(id)));
    const completedOrClaimedSavedWakes = savedWakes.filter(w => ["claimed", "completed", "failed"].includes(w.status));
    const waitingSavedWakes = savedWakes.filter(w => w.status === "queued" || w.status === "deferred_issue_execution");
    if (reblock !== "none") {
      const detail = JSON.stringify({
        runs: runs.map(r => [r.id, r.status, r.errorCode, r.startedAt, r.contextSnapshot?.wakeReason]),
        task: { status: task.status, unblockDescriptor: task.unblockDescriptor },
        wakes: wakes.map(w => [w.status, w.runId]),
      });
      expect(startedContinuations, `no continuation starts against the board's newer block: ${detail}`).toHaveLength(0);
      expect(savedRunStarts, `saved comments are not delivered to a started run: ${detail}`).toHaveLength(0);
      expect(completedOrClaimedSavedWakes, `saved comments stay deferred: ${detail}`).toHaveLength(0);
      expect(task, "the newer board decision owns the next version").toMatchObject({
        status: "blocked", statusVersion: issue!.statusVersion + 2, unblockDescriptor: descriptor,
      });
      expect(waitingSavedWakes.map(wake => queuedCommentIdsFromWakePayload(wake.payload)),
        "one waiting request keeps both saved comments in order").toEqual([ids]);
    } else {
      const detail = JSON.stringify({
        runs: runs.map(r => [r.id, r.status, r.errorCode, r.startedAt, r.contextSnapshot?.wakeCommentIds,
          r.contextSnapshot?.savedPersonDecision, r.contextSnapshot?.wakeReason]),
        task: { status: task.status, statusVersion: task.statusVersion },
      });
      expect(continuationRuns, `the recovery-owned block lift starts exactly one continuation run: ${detail}`).toHaveLength(1);
      expect(startedContinuations, `exactly one turn starts: ${detail}`).toHaveLength(1);
      expect(savedRunStarts.map(row => row.id)).toEqual([continuationRuns[0]!.id]);
      expect(waitingSavedWakes).toEqual([]);
      expect(continuationRuns[0]!.status).toBe("succeeded");
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: ids })).toEqual(savedIds);
      expect(continuationRuns[0]!.contextSnapshot?.wakeCommentIds).toEqual(ids);
      expect(queuedCommentIdsFromRunContext(continuationRuns[0]!.contextSnapshot)).toEqual(ids);
      expect(task.status).toBe("in_progress");
    }
    // The sequential re-block is a control on the existing veto. In the race
    // the receipt must name the intermediate lift, never either blocked state.
    if (reblock !== "after") {
      expect(queued[0]!.contextSnapshot?.savedPersonDecision).toMatchObject({
        status: "todo", statusVersion: issue!.statusVersion + 1, coalescedWakeId: wakeId, sourceRunId,
      });
    }
  }

  it("starts one turn with both saved comments in order after controller settling lifts the recovery-owned block", async () => {
    await occurrence("none");
  }, 60_000);

  it("control: a newer board block still refuses the turn and keeps both comments saved", async () => {
    await occurrence("after");
  }, 60_000);

  it("serializes a board block racing the lift before the saved comments start", async () => {
    await occurrence("during");
  }, 60_000);
});
