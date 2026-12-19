import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, onTestFinished } from "vitest";
import {
  agents, agentWakeupRequests, chatDeliveries, chatGitHubReviews, companies, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { heartbeatService, shouldAutoCheckoutIssueForWake } from "../../services/heartbeat.js";
import { issueService } from "../../services/issues.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../../services/workspace-recovery.js";
import { resumeDeferredChatWake } from "../../services/durable-chat-wakeup.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../../services/heartbeat/run-admission.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A GitHub review the server stopped as superseded while its workspace was only prepared, whose epoch the workspace already
// set aside: the recovery worker settles its hold with nothing to recover and keeps the task's block for a person's message.
// The wakes here are the real ones: the newer push's review comes through the signed webhook and the inbound path (the review
// policy's own wake, acting as its responsible user), and the linked person's message through the chat runtime's message
// callback. The stopped review and its hold are written as the server's Stop and the run's no-replay settlement write them.
// Real PostgreSQL; the worker's sweep, the deferred-work pass, the stranded-work sweep, the chat wake's own resume, the
// heartbeat's admission and its checkout.
describeEmbeddedPostgres("a superseded review's kept block, through the GitHub webhook and inbound path", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  /** The server's Stop of the review run (superseded, workspace only prepared, its epoch set aside) and the retained-file
   * hold its no-replay settlement writes, blocking the task. */
  async function stopAsSupersededOnRetiredEpoch(f: Awaited<ReturnType<typeof rev.toolReplyFixture>>) {
    const companyId = f.companyId, issueId = f.session.issueId, runId = f.run.id, agentId = f.assignedAgentId;
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), earlierRunId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-3-${leaseId}`;
    const finishedAt = new Date();
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 3_600_000),
      finishedAt: new Date(finishedAt.getTime() - 3_000_000) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: false, source: { kind: "empty" },
        location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, snapshotId, writerRunId: null },
      remoteWorkspaceAbandonedEpochs: [{ schema: "paperclip.remote-workspace-abandoned-epoch.v1", epoch: 3, runId, snapshotId,
        location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, abandonedAt: finishedAt.toISOString(),
        retainUntil: new Date(Date.now() + 7 * 86_400_000).toISOString() }] } });
    const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: earlierRunId, issueId, phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: "final", epoch: 2, snapshotId } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: save!.id, sourceRunId: earlierRunId, generation: 2, epoch: 2, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "a".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "github_review_superseded", runtimeMode: "native",
      nativeIssueId: issueId, issueId, startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      resultJson: { cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
        reason: "A replacement GitHub review is queued for the current head", recordedAt: finishedAt.toISOString() },
      workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] } },
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 3, state: "prepared", snapshotId } } }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      releasedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteCwd, pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId, leaseId, provider: "sandbox-test", providerLeaseId, state: "destroyed", confirmedAt: finishedAt.toISOString() } } });
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", nextAction: "Recovering saved work…", resolvedAt: finishedAt, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "github_review_superseded", workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        systemRecovery: createSystemRecovery(runId),
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } }).returning();
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: finishedAt, executionRunId: null, executionLockedAt: null,
      executionAgentNameKey: null }).where(eq(issues.id, issueId));
    return hold!;
  }

  it("never-OK: the automatic review waits behind the kept block; a linked person's separate GitHub message runs once and continues the task", async () => {
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    const issueId = f.session.issueId;
    // The task's review is the automatic one, as the review policy started it.
    const [delivery] = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const context = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
      sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Review", body: "", draft: false,
        base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "e".repeat(40) }, user: { id: 42, login: "octocat" }, labels: [] } },
    randomUUID())!;
    await db.update(chatDeliveries).set({ normalizedEvent: { ...delivery!.normalizedEvent, githubAutomatic: { context } } })
      .where(eq(chatDeliveries.id, delivery!.id));
    const heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
    onTestFinished(() => resetProcessRunAdmissionForTests());
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, f.companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.assignedAgentId));
    await db.update(issues).set({ status: "in_progress", executionRunId: f.run.id, executionAgentNameKey: "maya", executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));

    // While the review runs, a push to a newer head: the review policy's own wake, saved behind the running review.
    const pull = { number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: "f".repeat(40) }, user: { id: 42, login: "octocat" }, labels: [] };
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull) : undefined);
    const webhook = gh.signedGitHubWebhookRequest({ event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
      payload: { action: "synchronize", installation: { id: 2468 },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
        sender: { id: 42, login: "octocat" }, pull_request: pull } });
    expect((await f.service.handleWebhook(f.endpoint.publicId, "github", webhook)).status).toBe(202);
    const saved = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.assignedAgentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`)));
    await expect.poll(async () => (await saved()).length, { timeout: 15_000 }).toBe(1);
    const [automatic] = await saved();
    expect((await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.issueId, issueId))).length,
      "the newer push's review receipt").toBeGreaterThan(0);

    // The server stops the review as superseded; its hold blocks the task. The worker settles it and keeps the block.
    const hold = await stopAsSupersededOnRetiredEpoch(f);
    const runtime = environmentRuntimeService(db, { drivers: [] });
    const sweep = async () => { const work = await reconcileRetainedWorkspaces(db, runtime, async () => {}); await Promise.all(work ?? []); };
    await sweep();

    // Every pass that could start it: the automatic review stays saved, nothing runs, and the block keeps its route.
    const queuedRuns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const passes = async () => {
      for (let i = 0; i < 2; i++) {
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
        await resumeDeferredChatWake(db, { companyId: f.companyId, agentId: f.assignedAgentId, issueId, requestId: automatic!.id,
          recoverySweep: true }).catch(() => undefined);
        await sweep();
      }
    };
    await passes();
    const [blocked] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect({ started: (await queuedRuns()).length, task: blocked!.status, route: blocked!.unblockDescriptor,
      automatic: (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, automatic!.id)))[0]?.status })
      .toEqual({ started: 0, task: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) },
        automatic: "deferred_issue_execution" });
    const [settled] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
    expect({ blockKept: (settled!.evidence.supersededReviewSettlement as { blockKept?: boolean } | undefined)?.blockKept,
      fence: (settled!.evidence.automaticRecovery as { replay?: string } | undefined)?.replay }, "the settled hold keeps its fence")
      .toEqual({ blockKept: true, fence: "blocked" });

    // The linked person's own message on the pull request: it runs once, and continues the task.
    await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github",
      thread: makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:418" }).thread, trigger: "mention",
      message: makeMessage({ id: "41802", text: `@${f.endpoint.botUsername} please also check the tests`, userId: "42",
        userName: "octocat", mentioned: true }) });
    await expect.poll(async () => (await queuedRuns()).length, { timeout: 15_000 }).toBe(1);
    await passes();
    const runs = await queuedRuns();
    const [message] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
      sql`${issueComments.body} like '%please also check the tests%'`));
    expect({ runs: runs.length, source: runs[0]?.contextSnapshot?.source, carries: runs[0]?.contextSnapshot?.wakeCommentId })
      .toEqual({ runs: 1, source: "chat:github", carries: message!.id });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (shouldAutoCheckoutIssueForWake({ contextSnapshot: runs[0]!.contextSnapshot, issueStatus: task!.status,
      issueAssigneeAgentId: task!.assigneeAgentId, issueExecutionState: task!.executionState, isDependencyReady: true, agentId: runs[0]!.agentId }))
      await issueService(db).checkout(issueId, runs[0]!.agentId, ["todo", "backlog", "blocked"], runs[0]!.id, { companyId: f.companyId });
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status, "the person's message continues the task")
      .toBe("in_progress");
  }, 180_000);
});
