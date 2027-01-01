// Fork: somebody stops an agent while the task's folder is being set up, and writes again before the old computer has confirmed
// that it stopped. Such a start changed nothing. Her message must start once that stop is confirmed, also where an earlier version
// left a hold behind, and never without it. Real Stop route, queue, admission and PostgreSQL. No provider is called: the
// computer's answers are given by hand, and a start counts when it reaches the choice of its runtime.
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, environmentLeases, environments, executionWorkspaces,
  heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { LEGACY_RECOVERY_CAUSE } from "../services/legacy-execution-recovery.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA } from "../services/remote-workspace-unchanged-baseline.js";
import { prepareSandboxStopAndRetain, settleStopOnlyCleanup } from "../services/sandbox-stop-and-retain.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { readyController } from "./helpers/ready-controller.fork.js";

describeAttentionEmbeddedPostgres("a message after a Stop during the folder's set-up", () => {
  const h = createAttentionServiceHarness();
  let leave: () => Promise<void>;
  beforeEach(async () => { leave = await readyController(h.db); });
  afterEach(() => leave());
  const held = { status: "deferred_issue_execution", runId: null, reason: "previous_execution_unverified" };

  /** The stopped start as it lies there while its computer hasn't answered: folder unchanged, run already judged, task blocked. */
  async function stoppedSetup() {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany();
    const userId = randomUUID(), environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } })
      .where(eq(agents.id, workerId));
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    const [task] = await db.insert(issues).values({ companyId, title: "Check the figures", status: "in_progress",
      createdByUserId: userId, responsibleUserId: userId, assigneeAgentId: workerId }).returning();
    const issueId = task!.id;
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    }).use("/api", agentRoutes(db, {})).use(errorHandler);
    const stop = (id: string) => request(app).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);

    const starts: string[] = [], ready = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async id => {
      starts.push(id);
      if (starts.length > 1) return void await stop(id); // The next start got this far. It ends here, before any provider call.
      ready.resolve();
      await release.promise;
    } });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId)))
      .orderBy(heartbeatRuns.createdAt);
    const first = await heartbeat.wakeup(workerId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    const runId = first!.id;
    let leaseId!: string;
    try {
      await heartbeat.resumeQueuedRuns();
      await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
      expect(starts).toEqual([runId]);
      const [box] = await db.insert(environmentLeases).values({ companyId, issueId, environmentId, heartbeatRunId: runId, provider: "test-only",
        providerLeaseId, metadata: { driver: "sandbox", agentId: workerId, pluginId: randomUUID(),
          sandboxLeaseAcquisition: { outcome: "created", providerLeaseId } } }).returning();
      leaseId = box!.id;
      expect(await prepareSandboxStopAndRetain(db, box!)).not.toBeNull();
      await stop(runId);
    } finally {
      release.resolve();
      await heartbeat.drainActiveRunExecutions();
    }
    // A start in a sandbox has only the sandbox's lease, not the one of this machine that the bench's agent also got.
    await db.delete(environmentLeases).where(and(eq(environmentLeases.heartbeatRunId, runId), ne(environmentLeases.id, leaseId)));
    // What the folder's release writes when the start changed nothing in it.
    const workspaceId = randomUUID(), snapshotId = randomUUID();
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, mode: "isolated_workspace", strategyType: "git_worktree",
      name: "Task folder", metadata: { [UNCHANGED_BASELINE_KEY]: { schema: UNCHANGED_BASELINE_SCHEMA, epoch: 1, runId, snapshotId,
        releasedAt: new Date().toISOString() } } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ remoteWorkspace: {
      schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId, remoteCwd: "/fixture", epoch: 1,
      state: "saved", snapshotId } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await settleUnrecoverableExecutions(db);

    const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
    const hold = async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, LEGACY_RECOVERY_CAUSE))))[0];
    const stopState = async () => (await runs())[0]!.resultJson?.executionCancellation;
    // The scene itself: the rows a real start of this kind left behind.
    expect((await runs())[0]).toMatchObject({ status: "cancelled", runtimeMode: "legacy", resultJson: {
      preDispatchCancellationSettledAt: expect.any(String), startupPreparationSettledAt: expect.any(String) } });
    expect(await stopState()).toMatchObject({ state: "requested" });
    expect(await hold()).toMatchObject({ status: "resolved", outcome: "blocked" });
    expect(await lease()).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });

    return { runId, starts, runs, lease, hold, stopState, providerLeaseId,
      async write(body: string) {
        const { id } = await issueService(db).addComment(issueId, body, { userId });
        await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: id, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, commentId: id, wakeCommentId: id, source: "issue.comment", wakeReason: "issue_commented" } });
        return id;
      },
      /** Half a minute later the server looks at the messages laid aside, as its worker does. Every start it makes runs to its end. */
      async look() {
        await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      },
      waiting: () => db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
        reason: sql<string>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'` }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_commented"))),
      /** One more try to stop the computer, with this answer. */
      async answer(receipt?: { state: string; providerLeaseId: string }) {
        const claim = await environmentRuntimeService(db).claimPredecessorStopOnly({ companyId, leaseId, heartbeatRunId: runId });
        expect(claim).toBeTruthy();
        return settleStopOnlyCleanup(db, claim!.snapshot, { attemptId: claim!.attemptId, receipt });
      } };
  }

  it("starts once the computer's stop is confirmed late, and not without that", async () => {
    const t = await stoppedSetup();
    const commentId = await t.write("Only May, please.");
    // No answer, and the answer of another computer.
    for (const receipt of [undefined, { state: "stopped", providerLeaseId: randomUUID() }]) {
      expect(await t.answer(receipt)).toMatchObject({ status: "pending_cleanup" });
      await t.look();
      expect(t.starts).toEqual([t.runId]);
      expect(await t.hold()).toMatchObject({ status: "resolved", outcome: "blocked" });
      expect(await t.stopState()).toMatchObject({ state: "requested" });
      expect(await t.waiting()).toEqual([held]);
    }
    expect(await t.answer({ state: "stopped", providerLeaseId: t.providerLeaseId })).toMatchObject({ status: "released", cleanupStatus: "success" });
    // The confirmation itself settles the Stop and takes the hold away. Nobody has to write once more.
    expect(await t.stopState()).toMatchObject({ state: "acknowledged", proof: "preparation_settled" });
    expect(await t.hold()).toMatchObject({ status: "resolved", outcome: "false_positive" });
    await t.look();
    await t.look();
    const [, next, ...more] = await t.runs();
    expect(next?.contextSnapshot).toMatchObject({ wakeCommentId: commentId });
    expect(more).toEqual([]);
    expect(t.starts).toEqual([t.runId, next!.id]);
  }, 120_000);

  it.each([["gives way to her next message once the computer's stop is confirmed", true],
    ["stays while it isn't (control)", false]] as const)("the hold an earlier version left behind %s", async (_name, confirmed) => {
    const t = await stoppedSetup();
    // An earlier version wrote the confirmation on the lease and left the hold as it was.
    const lease = await t.lease();
    if (confirmed) await h.db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", failureReason: null, releasedAt: new Date(),
      metadata: sql`(${environmentLeases.metadata} - 'sandboxStopAndRetain') || ${JSON.stringify({ pendingCleanupInFlight: false,
        remoteExecutionTermination: remoteTerminationReceipt(lease, { state: "stopped", providerLeaseId: t.providerLeaseId }) })}::jsonb` })
      .where(eq(environmentLeases.id, lease.id));
    const commentId = await t.write("Only May, please.");
    await t.look();
    await t.look();
    const [, next, ...more] = await t.runs();
    expect(more).toEqual([]);
    expect(t.starts, JSON.stringify(await t.waiting())).toEqual(confirmed ? [t.runId, next?.id] : [t.runId]);
    if (confirmed) expect(next?.contextSnapshot).toMatchObject({ wakeCommentId: commentId });
    else {
      expect(next).toBeUndefined();
      expect(await t.waiting()).toEqual([held]);
    }
  }, 120_000);
});
