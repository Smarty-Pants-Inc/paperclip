// test-budget:allow-standalone-db: fork-only real-Postgres RED beside the upstream workspace-recovery admission suite.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import {
  agentWakeupRequests, agents, authUsers, companyMemberships, environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import {
  action, boardRecoveryApp, db, run, seed, useWorkspaceRecoveryFixture,
} from "../services/__tests__/workspace-recovery-fixture.js";
import { adapterExecutionControls, createAdapterExecutionControl } from "../services/adapter-execution-control.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { callbacks } from "../services/heartbeat/__tests__/run-control-fixtures.js";
import { createHeartbeatRunControl } from "../services/heartbeat/run-control.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { heartbeatService } from "../services/heartbeat.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../services/issue-queued-comment-queue.js";
import { recordRequiredWorkspaceRestoreFailure } from "../services/legacy-execution-recovery.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../services/workspace-recovery.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("../services/environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("an explicit continuation carrying saved comments after the board re-blocks the task", () => {
  useWorkspaceRecoveryFixture(targets);

  async function occurrence(reblock: boolean) {
    const f = await seed("native", true, "keep_running", false, false), original = await run(f.runId);
    await db.insert(authUsers).values({ id: "board", name: "Board", email: "board@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: "board", status: "active", membershipRole: "owner" });
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await db.update(heartbeatRuns).set({
      status: "cancelled", nativePhase: "terminal_failure", errorCode: "cancelled", resultJson: {
        cancelledByActorType: "user", cancelledByUserId: "board",
        cancellation: requestedRunCancellation({ cancelledByActorType: "user", cancelledByUserId: "board" }, "Stop"),
        executionCancellation: { state: "requested", requestedAt: new Date().toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId: f.runId, companyId: f.companyId, issueId: f.issueId,
          scope: "run", reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
          intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() },
      },
    }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null, metadata: f.lease.metadata })
      .where(eq(environmentLeases.id, f.lease.id));

    const deps = callbacks(db), control = createHeartbeatRunControl(db, deps), execution = createAdapterExecutionControl();
    const queueDeps = createHeartbeatQueueTestDependencies(db);
    queueDeps.activeRunExecutions = deps.activeRunExecutions;
    queueDeps.getAgent.mockResolvedValue((await db.select().from(agents).where(eq(agents.id, original.agentId)))[0]);
    queueDeps.instanceSettings.getExperimental.mockResolvedValue({ enableAgentChat: true, enableNativeRunner: true } as Awaited<ReturnType<typeof queueDeps.instanceSettings.getExperimental>>);
    const queue = createHeartbeatQueue(db, queueDeps);
    vi.mocked(deps.enqueueWakeup).mockImplementation(queue.enqueueWakeup);
    queueDeps.liveRunExecutions.has.mockImplementation(id => deps.activeRunExecutions.has(id));

    // Occupy the agent's only slot so the continuation queues without launching.
    const [occupier] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: original.agentId, status: "running", invocationSource: "assignment",
      startedAt: new Date(),
    }).returning();
    deps.activeRunExecutions.add(f.runId); adapterExecutionControls.set(f.runId, execution);

    const postStopComment = async (body: string) => (await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "board", body,
    }).returning())[0]!;
    const first = await postStopComment("Please continue from the saved work.");
    const followup = await postStopComment("Also keep the existing draft.");
    const ids = [first.id, followup.id];
    const enqueue = async (comment: typeof first) => queue.enqueueWakeup(original.agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: comment.authorUserId!,
      payload: { issueId: f.issueId, commentId: comment.id, mutation: "comment", resumeIntent: true, followUpRequested: true },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment.id, wakeCommentId: comment.id,
        wakeCommentIds: [comment.id], source: "issue.comment", wakeReason: "issue_commented", resumeIntent: true, followUpRequested: true },
    });
    const firstQueued = await enqueue(first);
    expect(firstQueued?.status, "first saved comment queues behind occupied capacity").toBe("queued");
    const second = await enqueue(followup);
    expect(second?.id, "second saved comment coalesces into the first queued run").toBe(firstQueued!.id);
    expect(await queue.claimQueuedRun(firstQueued!)).toBeNull();
    expect((await run(firstQueued!.id)).status).toBe("queued");

    await recordRequiredWorkspaceRestoreFailure(db, await run(f.runId), { workspaceRestoreFailure: "restore_failed" }, f.lease);
    const [preservation] = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${f.runId}`)));
    expect(preservation, "the copyback hold is opened").toBeDefined();
    f.actionId = preservation!.id; f.input.actionId = preservation!.id;
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.failure?.code).toBe("agent_stop_unconfirmed");
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { ...f.lease.metadata, remoteExecutionTermination: remoteTerminationReceipt(f.lease, { providerLeaseId: f.providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, f.lease.id));
    await control.acknowledgeRemoteStop(f.runId, f.companyId);
    expect((await run(f.runId)).resultJson?.executionCancellation).toMatchObject({ state: "acknowledged", proof: "provider_termination_receipt" });
    deps.activeRunExecutions.delete(f.runId); execution.finish(); adapterExecutionControls.delete(f.runId);
    await control.resumeRemoteStopComments(await run(f.runId));
    await vi.waitFor(async () => {
      const work = await reconcileRetainedWorkspaces(db, f.environmentRuntime, async current => {
        if (current.id === f.runId) await Promise.all([control.resumeRemoteStopComments(current), control.resumeRemoteStopComments(current)]);
      }) ?? [];
      await Promise.all(work);
      expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
    }, { timeout: 10_000, interval: 10 });
    expect(await queue.startNextQueuedRunForAgent(original.agentId)).toEqual([]);
    expect(await queue.claimQueuedRun(await run(firstQueued!.id))).toBeNull();
    expect((await run(firstQueued!.id)).status).toBe("cancelled");
    await Promise.all([control.resumeRemoteStopComments(await run(f.runId)),
      control.resumeRemoteStopComments(await run(f.runId))]);
    expect((await action(f.actionId)).evidence).toMatchObject({ automaticRecovery: { replay: "explicit_user_continuation" } });

    const runsForIssue = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`)).orderBy(asc(heartbeatRuns.createdAt));
    let queued = (await runsForIssue()).filter(row => row.status === "queued");
    expect(queued, "the copyback leaves one explicit continuation queued behind capacity").toHaveLength(1);
    const continuation = queued[0]!;
    expect(continuation.contextSnapshot).toMatchObject({ previousRunId: f.runId,
      explicitUserContinuation: { previousRunId: f.runId }, wakeCommentIds: ids });
    let descriptor: { owner: "board"; action: string } | null = null;
    if (reblock) {
      descriptor = { owner: "board" as const, action: "Wait for board sign-off." };
      const response = await request(boardRecoveryApp({ userId: "board", source: "local_implicit" }))
        .patch(`/api/issues/${f.issueId}`).send({ status: "blocked", unblockDescriptor: descriptor });
      expect(response.status, response.body.error).toBe(200);
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(task).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
    }

    // Free capacity, then run the ordinary worker pass.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, occupier.id));
    // A quick command adapter lets the control run complete; the explicit continuation was already admitted above.
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('continuation-ran')"] } })
      .where(eq(agents.id, original.agentId));
    const worker = heartbeatService(db);
    await worker.resumeQueuedRunsForAgent(f.companyId, original.agentId);
    await worker.drainActiveRunExecutions();

    const afterRuns = await runsForIssue();
    const afterTask = (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)).orderBy(asc(agentWakeupRequests.requestedAt));
    const continuationRuns = afterRuns.filter(row => row.contextSnapshot?.previousRunId === f.runId);
    const startedContinuations = continuationRuns.filter(row => row.startedAt);
    const savedIds = new Set(ids);
    const savedRunStarts = afterRuns.filter(row => row.startedAt && queuedCommentIdsFromRunContext(row.contextSnapshot).some(id => savedIds.has(id)));
    const savedWakes = wakes.filter(w => queuedCommentIdsFromWakePayload(w.payload).some(id => savedIds.has(id)));
    const completedOrClaimedSavedWakes = savedWakes.filter(w => ["claimed", "completed", "failed"].includes(w.status));
    const waitingSavedWakes = savedWakes.filter(w => w.status === "queued" || w.status === "deferred_issue_execution");
    if (reblock) {
      const noRunStarts = JSON.stringify({
        runs: afterRuns.map(r => [r.id, r.status, r.errorCode, r.startedAt, r.contextSnapshot?.wakeReason]),
        task: { status: afterTask.status, unblockDescriptor: afterTask.unblockDescriptor },
        wakes: wakes.map(w => [w.status, w.runId]),
      });
      expect(startedContinuations, `no run starts against the board's newer block: ${noRunStarts}`).toHaveLength(0);
      const anyNewStart = afterRuns.filter(row => row.id !== f.runId && row.id !== occupier.id && row.startedAt);
      expect(anyNewStart, `no other run starts against the board's newer block: ${noRunStarts}`).toHaveLength(0);
      expect({ status: afterTask.status, unblockDescriptor: afterTask.unblockDescriptor },
        "the task stays blocked with its descriptor").toEqual({ status: "blocked", unblockDescriptor: descriptor });
      expect(savedRunStarts, "the saved comments are not delivered to a started run").toHaveLength(0);
      expect(completedOrClaimedSavedWakes, "the saved comments stay deferred").toHaveLength(0);
      expect(waitingSavedWakes.map(wake => queuedCommentIdsFromWakePayload(wake.payload)),
        "one waiting request keeps both saved comments in order").toEqual([ids]);
    } else {
      expect(continuationRuns, `the continuation runs exactly once: ${JSON.stringify({
        runs: afterRuns.map(r => [r.id, r.status, r.errorCode, r.startedAt, r.contextSnapshot?.wakeReason]),
        task: { status: afterTask.status, unblockDescriptor: afterTask.unblockDescriptor },
      })}`).toHaveLength(1);
      expect(startedContinuations).toHaveLength(1);
      expect(continuationRuns[0]!.status).toBe("succeeded");
      expect(continuationRuns[0]!.contextSnapshot?.wakeCommentIds).toEqual(ids);
      expect(afterTask.status).toBe("in_progress");
    }
  }

  it("re-blocking while the continuation waits for capacity keeps it from starting", async () => {
    await occurrence(true);
  }, 60_000);

  it("control: without the re-block, the continuation runs exactly once", async () => {
    await occurrence(false);
  }, 60_000);
});
