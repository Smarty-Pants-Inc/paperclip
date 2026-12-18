// test-budget:allow-standalone-db: fork-only proof that a superseded GitHub review's newer push reaches its run through the real inbound owner; the owning chat-channel suites are upstream files that fork cases may not extend
// Fork: when the system stops a GitHub review as superseded, the newer push's reply is saved by real GitHub ingress as a
// deferred chat-inbound request behind the stopped run's holds. The stale-run gate settles those holds for the work that
// follows; the request is released only by its inbound owner (resumeDeferredChatWake), and its run carries the new
// comment, never the old delivery. Real Postgres, real GitHub ingress, the real inbound owner, the real heartbeat
// wakeup and the real run-dispatch gate; the provider runtime is the chat harness's fake SDK.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished } from "vitest";
import { agents, agentWakeupRequests, approvals, environmentLeases, heartbeatRuns, issueApprovals, issueRecoveryActions, issues,
  issueThreadInteractions, runIdentityContexts } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { resumeDeferredChatWake } from "../services/durable-chat-wakeup.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { extractWakeCommentIds, heartbeatService } from "../services/heartbeat.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../services/workspace-restore-recovery-state.js";
import { runningProcesses } from "../adapters/index.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage } from "./chat-channels/providers.js";
import { createChatChannelHarness } from "./chat-channels/harness.js";
import { createGitHubHarness } from "./chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "./chat-channels/github-review-harness.js";

describeEmbeddedPostgres("a superseded GitHub review's newer push, through the real inbound owner (fork)", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  it.each(["settled", "save-owed"] as const)(
    "releases the newer push's saved request through its owner; its run carries the new comment, never the old review (%s)",
    async shape => {
      const f = await rev.subscribedGitHubFixture("github:paperclipai/paperclip:421");
      const issueId = f.conversation.issueId!, companyId = f.companyId, agentId = f.assignedAgentId;
      const heartbeat = heartbeatService(db);
      const gate = (runId: string) => createRunDispatch(db).cancelStaleQueuedRun({ companyId, runId, expectedStatus: "queued", now: new Date() });
      const sourceRunId = randomUUID(), capacityRunId = randomUUID(), stoppedAt = new Date(Date.now() - 60_000);
      const initial = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)))[0]!;
      await db.update(agentWakeupRequests).set({ status: "completed", runId: sourceRunId, finishedAt: stoppedAt })
        .where(eq(agentWakeupRequests.id, initial.id));
      // One slot, taken elsewhere: queued runs stay queued for the gate, as in the record's busy reviewer.
      await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      await db.insert(heartbeatRuns).values({ id: capacityRunId, companyId, agentId, status: "running", contextSnapshot: { issueId: randomUUID() } });
      runningProcesses.set(capacityRunId, { child: {} as never, graceSec: 0, processGroupId: null });
      onTestFinished(() => { runningProcesses.delete(capacityRunId); });
      // The review the server stopped as superseded (app.ts stopSupersededGitHubReviewRun), on its prepared workspace.
      const leaseId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "cancelled", errorCode: "github_review_superseded",
        startedAt: new Date(stoppedAt.getTime() - 60_000), finishedAt: stoppedAt, runtimeMode: "native", nativeIssueId: issueId,
        wakeupRequestId: initial.id,
        contextSnapshot: { issueId, source: "chat:github", wakeCommentId: initial.payload?.commentId, wakeCommentIds: [initial.payload?.commentId] },
        resultJson: { cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "A replacement GitHub review is queued for the current head", recordedAt: stoppedAt.toISOString() } },
        runnerProfileJson: { remoteWorkspace: { schema: remoteWorkspaceRunReferenceSchema.shape.schema.value, workspaceId: randomUUID(),
          leaseId, providerLeaseId: "sandbox-1", remoteCwd: "/workspace", epoch: 1, state: "prepared", snapshotId: null } } });
      await db.insert(environmentLeases).values({ id: leaseId, companyId, heartbeatRunId: sourceRunId, status: "released",
        updatedAt: new Date(stoppedAt.getTime() - 60_000) });
      // It ran under its own identity, which became the task's continuation identity (run-identity.ts).
      const [identity] = await db.insert(runIdentityContexts).values({ companyId, runId: sourceRunId, revision: 1, cause: "chat_message",
        correlationId: randomUUID(), acceptedAt: stoppedAt }).returning();
      await db.update(issues).set({ continuationIdentityContextId: identity!.id, executionRunId: null }).where(eq(issues.id, issueId));
      // Its holds: the watchdog hold (settled by the real settlement pass under the no-replay policy) and its
      // native-workspace hold, the save exhausted (source_unavailable). "settled": the fallback refused for good
      // (workspace_authority_changed); "save-owed": not yet checked.
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
        ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: sourceRunId,
        nextAction: "Inspect the stopped review run before continuing.", evidence: { runId: sourceRunId } });
      await settleUnrecoverableExecutions(db, new Date());
      const systemRecovery = { ...createSystemRecovery(sourceRunId), state: "exhausted" as const, attempts: 1, revision: 2,
        failure: { code: "source_unavailable", retryClass: "use_alternative_strategy", evidenceFingerprint: "source" } };
      const refusal = { generationId: systemRecovery.generationId, reason: "workspace_authority_changed", checks: 3,
        checkedAt: Date.now() - 30_000, nextCheckAt: null };
      const [workspaceHold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "resolved", outcome: "blocked", ownerType: "board", attemptCount: 1, resolvedAt: new Date(),
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${sourceRunId}`,
        nextAction: "Paperclip is saving the files from the stopped run.",
        evidence: { runId: sourceRunId, originalFailureCode: "github_review_superseded", workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA }, continuationDelivery: "invalidated",
          workspaceRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA.replace("workspace-restore-recovery", "workspace-recovery"),
            runId: sourceRunId, status: "blocked", stage: "verifying_stop", attempt: 1, requestIds: [] }, systemRecovery,
          ...(shape === "settled" ? { retainedSourceFallbackCheck: refusal } : {}),
          automaticRecovery: { runId: sourceRunId, replay: "blocked", actionOutcome: "unknown", policy: "preserve_without_replay_v1",
            recordedAt: new Date().toISOString() } } }).returning();

      // The newer push: the author's reply arrives through real GitHub ingress and the real heartbeat wakeup.
      f.wakeup.mockImplementation(heartbeat.wakeup);
      await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread: f.thread,
        trigger: "subscribed_message", message: makeMessage({ id: "42101", text: "Pushed a fix; please review the new head",
          userId: "42", userName: "octocat" }) });
      const comment = (await h.readIssueCommentsByIssueId(issueId)).find(row => row.body.includes("review the new head"))!;
      const [request] = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)))
        .filter(row => row.id !== initial.id);
      expect(request).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(request!.idempotencyKey).toMatch(/^chat-inbound:/);

      const runsFor = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .filter(run => run.wakeupRequestId === request!.id);
      if (shape === "save-owed") {
        // While the stopped run's save is still owed, the owner keeps the request saved: no run, nothing skipped.
        await resumeDeferredChatWake(db, { companyId, agentId, issueId, requestId: request!.id });
        expect(await runsFor()).toEqual([]);
        expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request!.id)))[0])
          .toMatchObject({ status: "deferred_issue_execution", runId: null });
        // Work without a message of its own meets the hold itself: refused, and the hold is not settled.
        const earlyId = randomUUID();
        await db.insert(heartbeatRuns).values({ id: earlyId, companyId, agentId, status: "queued",
          contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } });
        await db.update(issues).set({ executionRunId: earlyId }).where(eq(issues.id, issueId));
        expect(await gate(earlyId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
        expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, workspaceHold!.id)))[0]!.evidence)
          .toMatchObject({ automaticRecovery: { replay: "blocked" } });
        // Recovery ends: the fallback refuses for good.
        await db.update(issueRecoveryActions).set({ evidence: { ...workspaceHold!.evidence, retainedSourceFallbackCheck: refusal } })
          .where(eq(issueRecoveryActions.id, workspaceHold!.id));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      }
      // Work without a message of its own (the assigned-work sweep's) would take the superseded run's delivery: it
      // yields, and the hint goes to the request's owner.
      const sweepRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: sweepRunId, companyId, agentId, status: "queued",
        contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } });
      await db.update(issues).set({ executionRunId: sweepRunId }).where(eq(issues.id, issueId));
      expect(await gate(sweepRunId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(holds.map(hold => (hold.evidence.automaticRecovery as { replay?: string }).replay)).toEqual(["superseded", "superseded"]);
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));

      // The real owner releases the request: one run, carrying the new comment on the same conversation, and it passes.
      await resumeDeferredChatWake(db, { companyId, agentId, issueId, requestId: request!.id });
      const live = (await runsFor()).filter(run => run.status === "queued");
      expect(live).toHaveLength(1);
      expect(extractWakeCommentIds(live[0]!.contextSnapshot)).toEqual([comment.id]);
      expect(live[0]!.contextSnapshot?.chatConversationId).toBe(f.conversation.id);
      expect(live[0]!.retryOfRunId).toBeNull();
      await db.update(issues).set({ executionRunId: live[0]!.id }).where(eq(issues.id, issueId));
      expect(await gate(live[0]!.id)).toMatchObject({ outcome: "not_stale" });
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request!.id)))[0])
        .toMatchObject({ runId: live[0]!.id });
      // Never the old review: no run retries, continues or names it, and no card.
      const carryOn = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`(${heartbeatRuns.retryOfRunId} = ${sourceRunId} or (${heartbeatRuns.id} <> ${sourceRunId}
          and ${heartbeatRuns.contextSnapshot}::text like ${`%${sourceRunId}%`}))`));
      expect(carryOn).toEqual([]);
      expect(await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
        .where(eq(issueThreadInteractions.issueId, issueId))).toEqual([]);
      expect(await db.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
        .where(eq(issueApprovals.issueId, issueId))).toEqual([]);
    }, 180_000);
});
