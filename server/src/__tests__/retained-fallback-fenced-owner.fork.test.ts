import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, companies, controllerInstances, createDb, issueComments, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { settleExhaustedRetainedHold } from "../services/workspace-recovery-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { SUPERSEDED_REVIEW_REPLACEMENT_KEY } from "../services/superseded-review-replacement.js";

// A native run's remote workspace is held by a retained-file hold whose source can never be verified, and its
// saved-work recovery is exhausted. The fallback continues the task from the last committed save. The run's
// workspace-finalization owner receipt names a controller boot that is fenced: its container is gone and it never
// stopped cleanly. The main retained repair accepts the fenced boot as proof that the owner is gone for a remote save
// (workspace-recovery.ts passes recoverAcceptedRemoteSnapshot). The fallback must accept the same proof, or the hold
// waits on "ownership_busy" on every pass, with no end.
// Real PostgreSQL; the production fallback entry, ownership claim and controller-boot proof.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the retained-hold fallback with a dead workspace owner", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("retained-fallback-fenced-owner-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed(ownerBoot: "fenced" | "live", source: "superseded_review" | "failed" = "superseded_review") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), actionId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`, bootId = `boot-${randomUUID()}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-3-${leaseId}`;
    const finishedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(companies).values({ id: companyId, name: "Dead owner", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: "responsible-user" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: "blocked", assigneeAgentId: agentId,
      blockedTransitionAt: finishedAt });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    // The last committed save, written by an earlier run.
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 3_600_000),
      finishedAt: new Date(finishedAt.getTime() - 3_000_000) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 3, dirty: true, source: { kind: "empty" },
        location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, snapshotId, writerRunId: runId } } });
    const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: earlierRunId, issueId, phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: "final", epoch: 2, snapshotId } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: save!.id, sourceRunId: earlierRunId, generation: 2, epoch: 2, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "a".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    // The source run: native, cancelled, its remote workspace still `prepared`. Its finalization owner was a
    // controller boot in a container that is gone.
    const sourceStatus = source === "superseded_review" ? { status: "cancelled" as const, errorCode: "github_review_superseded" }
      : { status: "failed" as const, errorCode: "native_provider_overloaded" };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, ...sourceStatus,
      runtimeMode: "native", contextSnapshot: { issueId },
      createdAt: new Date(finishedAt.getTime() - 600_000), startedAt: new Date(finishedAt.getTime() - 590_000), finishedAt,
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 3, state: "prepared", snapshotId },
        nativeWorkspaceFinalizationOwner: { token: randomUUID(), controllerBootId: bootId, hostname: "container-that-is-gone",
          pid: 4242, processStartedAt: new Date(finishedAt.getTime() - 86_400_000).toISOString(), hostHash: "gone-process-space" } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    await db.insert(controllerInstances).values({ bootId, processSpace: "gone-process-space", pid: 4242,
      startedAt: new Date(finishedAt.getTime() - 86_400_000),
      leaseExpiresAt: ownerBoot === "fenced" ? new Date(finishedAt.getTime() + 60_000) : new Date(Date.now() + 60_000),
      ...(ownerBoot === "fenced" ? { fencedAt: new Date(finishedAt.getTime() + 120_000), fencedByEpoch: 1 } : {}) });
    // The source sandbox is destroyed, with its provider receipt.
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      releasedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteCwd, pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId, leaseId, provider: "sandbox-test", providerLeaseId, state: "destroyed", confirmedAt: finishedAt.toISOString() } } });
    // The retained-file hold: its source can never be verified, and saved-work recovery is exhausted.
    const system = { ...createSystemRecovery(runId), phase: "verify_execution", state: "exhausted", attempts: 6, retriesUsed: 5,
      failure: { code: "source_unavailable", retryClass: "service_required", evidenceFingerprint: "f".repeat(64) } };
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", nextAction: "Recovering saved work…", resolvedAt: finishedAt, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: sourceStatus.errorCode, workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        systemRecovery: system,
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    return { companyId, issueId, runId, actionId };
  }

  const settle = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    return settleExhaustedRetainedHold({ db, environmentRuntime: environmentRuntimeService(db, { drivers: [] }),
      companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }, readSystemRecovery(action!.evidence)!);
  };

  it("continues from the last save when the owner's controller boot is fenced", async () => {
    const f = await seed("fenced", "failed");
    const settled = await settle(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    console.info("fenced owner", JSON.stringify({ settled, status: hold!.status, outcome: hold!.outcome,
      check: hold!.evidence.retainedSourceFallbackCheck, fallback: Boolean(hold!.evidence.retainedSourceFallback), task: task!.status }));
    expect((hold!.evidence.retainedSourceFallbackCheck as { reason?: string } | undefined)?.reason,
      "a fenced owner boot is not a busy owner").not.toBe("ownership_busy");
    expect(settled, "the hold is settled").toBe(true);
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(task!.status, "the task continues from the last save").toBe("todo");
  }, 60_000);

  // A GitHub review the system stopped as superseded is never continued automatically, with or without its
  // replacement: a continuation could carry the old review's GitHub delivery. Its hold is settled with no continuation.
  const runsAfter = async (f: Awaited<ReturnType<typeof seed>>) => {
    closeProcessRunAdmission();
    try {
      const heartbeat = heartbeatService(db);
      for (let i = 0; i < 2; i++) {
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      }
    } finally { resetProcessRunAdmissionForTests(); }
    return db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`));
  };

  it("lifts a superseded review's own block for its waiting replacement, which runs once", async () => {
    const f = await seed("fenced");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    // The exact wake the Stop bound to the stopped review: the replacement review, waiting behind the hold.
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: run!.agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, [SUPERSEDED_REVIEW_REPLACEMENT_KEY]: f.runId,
        _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(hold!.evidence.continuationDelivery, "the stopped review is not continued").toBe("not_requested");
    expect(task!.status, "nothing blocks the replacement review").toBe("todo");
    expect((await runsAfter(f)).map(queued => queued.contextSnapshot?.wakeReason), "the replacement review runs once").toHaveLength(1);
  }, 60_000);

  it("keeps a superseded review with no replacement blocked for a person, names the message route, and a message continues it", async () => {
    const f = await seed("fenced");
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(hold!.evidence.continuationDelivery, "the stopped review is not continued").toBe("not_requested");
    expect(task!.status, "the task keeps its block").toBe("blocked");
    expect(task!.unblockDescriptor, "the person sees the route").toMatchObject({ owner: "board", action: expect.stringMatching(/send a message/i) });
    expect(await runsAfter(f), "nothing runs by itself").toEqual([]);
    // The person's message continues the task.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "responsible-user", body: "Please review the latest head.", createdAt: new Date() });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: "responsible-user",
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const queued = await runsAfter(f);
    expect(queued.map(run => run.contextSnapshot?.wakeReason), "the message starts one run").toEqual(["issue_commented"]);
    // The run's own checkout, as the heartbeat does it at run start, takes the task and clears the block and its route.
    await issueService(db).checkout(f.issueId, run!.agentId, ["todo", "backlog", "blocked"], queued[0]!.id);
    const [claimed] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ status: claimed!.status, unblockDescriptor: claimed!.unblockDescriptor, executionRunId: claimed!.executionRunId },
      "no stale route once the message run has the task").toEqual({ status: "in_progress", unblockDescriptor: null, executionRunId: queued[0]!.id });
  }, 60_000);

  it("guard: an owner boot whose lease is still live keeps the hold waiting", async () => {
    const f = await seed("live");
    expect(await settle(f)).toBe(false);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked" });
    expect(hold!.evidence.retainedSourceFallback).toBeUndefined();
  }, 60_000);
});
