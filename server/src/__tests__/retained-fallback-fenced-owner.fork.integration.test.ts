import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, controllerInstances, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { settleExhaustedRetainedHold } from "../services/workspace-recovery-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { executionProjectionsForRuns } from "../services/execution-projection.js";
import { hasVerifiedWorkspaceRepair } from "../services/workspace-recovery-receipt.js";
import { readRemoteWorkspaceAuthority } from "../services/remote-workspaces.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { createAutomaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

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

  async function seed(ownerBoot: "fenced" | "live", source: "failed" | "user_stop" = "failed", issueStatus: "blocked" | "todo" = "blocked") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), actionId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`, bootId = `boot-${randomUUID()}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-3-${leaseId}`;
    const finishedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(companies).values({ id: companyId, name: "Dead owner", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: "responsible-user" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: issueStatus, assigneeAgentId: agentId,
      ...(issueStatus === "blocked" ? { blockedTransitionAt: finishedAt } : {}) });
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
    // The source run: native, failed, its remote workspace still `prepared`. Its finalization owner was a
    // controller boot in a container that is gone.
    // A person's Stop button records the run as the board's Stop route does: cancelled with no error code, by a user, with
    // the native stop acknowledged by a receipt, and no structured `cancellation` object (acknowledged-native-stop.test.ts).
    const sourceStatus = source === "user_stop"
      ? { status: "cancelled" as const, errorCode: null,
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "board-user",
          nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
            reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
            intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } } }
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
      evidence: { runId, originalFailureCode: sourceStatus.errorCode ?? undefined, workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        systemRecovery: system,
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    return { companyId, issueId, runId, actionId, agentId, workspaceId, snapshotId, earlierRunId };
  }

  const settle = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    return settleExhaustedRetainedHold({ db, environmentRuntime: environmentRuntimeService(db, { drivers: [] }),
      companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }, readSystemRecovery(action!.evidence)!);
  };

  it("continues from the last save when the owner's controller boot is fenced", async () => {
    const f = await seed("fenced");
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

  // What the task's run ledger shows for the source run: the production loader (the board reads this projection), which
  // selects only some run columns, so a Stop's actor and native receipt are not on the row it projects.
  const ledger = async (f: Awaited<ReturnType<typeof seed>>) => {
    const projection = (await executionProjectionsForRuns(db, f.companyId, [f.runId])).get(f.runId)!;
    return { label: projection.label, phase: projection.phase, nextAction: projection.nextAction };
  };
  const readFacts = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    return { hold: hold!, task: task!, run: run!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)! };
  };

  async function capAttempt(order: string) {
    const f = await seed("fenced");
    const reserved = order === "reserved";
    const action = order === "newer block" ? "Wait for the board's review." : "Confirm the release environment.";
    const cap = "pi_tool_call_limit_reached";
    await db.update(heartbeatRuns).set({ retryOfRunId: f.earlierRunId, scheduledRetryReason: cap, driverKind: "pi_rpc",
      contextSnapshot: { issueId: f.issueId, wakeReason: cap, livenessContinuationSourceRunId: f.earlierRunId },
      resultJson: reserved ? { firstTurnDispatchCommitted: true } : {} }).where(eq(heartbeatRuns.id, f.runId));
    // A first task without a prior decision: the legacy timing test would give
    // this receipt-less file hold authority over either block in the same window.
    if (!reserved) await db.update(issues).set({ unblockDescriptor: { owner: "board", action: "Confirm the release environment." } })
      .where(eq(issues.id, f.issueId));
    if (order === "newer block") await issueService(db).updateForCompany(f.issueId, f.companyId, {
      actorUserId: "responsible-user", status: "blocked", unblockDescriptor: { owner: "board", action },
    });
    return { f, reserved, action };
  }

  it.each(["unreserved", "newer block", "reserved"])("settles a cap attempt's files without granting a turn: %s", async order => {
    const { f, reserved, action } = await capAttempt(order);
    const before = await readFacts(f);
    expect(before.task.lastStatusDecisionId).toBeNull();
    if (!reserved) expect(before.task.unblockDescriptor).toMatchObject({ owner: "board", action });
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.authority).toMatchObject({ epoch: 4, writerRunId: null, snapshotId: f.snapshotId, location: null });
    expect(after.hold).toMatchObject({ status: "resolved", outcome: "restored", evidence: { executionReconciliation: {
      actorId: "workspace-recovery", retainedSourceFallback: { abandonedEpoch: 3, snapshotId: f.snapshotId } } } });
    expect(await hasVerifiedWorkspaceRepair(db, after.run)).toBe(true);
    expect.soft(after.hold.evidence.continuationDelivery).toBe(reserved ? "pending" : "not_requested");
    expect.soft(after.task).toMatchObject(reserved ? { status: "todo" } : { status: "blocked", unblockDescriptor: { owner: "board", action },
      blockedTransitionAt: before.task.blockedTransitionAt, statusVersion: before.task.statusVersion });
    expect.soft((await ledger(f)).phase === "queued").toBe(reserved);
    const heartbeat = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId));
    expect.soft(successors.map(row => row.status)).toEqual(reserved ? ["queued"] : []);
    expect(wakes.map(row => row.runId)).toEqual(successors.map(row => row.id));
  });

  /** Another recovery of the same run has saved its files. */
  async function savedBySibling(f: Awaited<ReturnType<typeof seed>>) {
    const { run, authority } = await readFacts(f);
    const sibling = randomUUID(), snapshotId = randomUUID();
    const { companyId, issueId, runId, workspaceId } = f;
    await db.insert(issueRecoveryActions).values({ id: sibling, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_restart_recovery_blocked", fingerprint: sibling, status: "resolved", outcome: "restored", ownerType: "system",
      nextAction: "Files saved.", evidence: { runId, workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId,
        status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, requestIds: [], retryable: false } } });
    const [op] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: runId, issueId, phase: "workspace_recovery", status: "succeeded", metadata: {
        recoveryActionId: sibling, storage: "remote_workspace", leaseId: authority.location!.leaseId,
        providerLeaseId: authority.location!.providerLeaseId, epoch: 3, generation: 3, snapshotId, sha256: "b".repeat(64) } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: op!.id, sourceRunId: runId, generation: 3, epoch: 3, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "b".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { ...authority, dirty: false,
      snapshotId, writerRunId: null } } }).where(eq(executionWorkspaces.id, workspaceId));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.runnerProfileJson, remoteWorkspace: {
      ...(run.runnerProfileJson!.remoteWorkspace as object), state: "saved", snapshotId } } }).where(eq(heartbeatRuns.id, runId));
    return { sibling, receiptId: op!.id };
  }

  it.each(["unreserved", "reserved"])("a sibling save settles the same cap attempt: %s", async order => {
    const { f, reserved, action } = await capAttempt(order);
    const { sibling, receiptId } = await savedBySibling(f);
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.hold.evidence.siblingWorkspaceRecovery).toMatchObject({ receiptId, recoveryActionId: sibling });
    expect(after.task).toMatchObject(reserved ? { status: "todo" } : { status: "blocked", unblockDescriptor: { owner: "board", action } });
  });

  // The run's interruption blocked the task and left the run to its files' hold. The receipt of the block is on the first one.
  it.each([
    ["continues from the last save", "its own", "todo"], ["was saved by a sibling", "its own", "todo"],
    ["continues from the last save", "an older", "blocked"], ["was saved by a sibling", "an older", "blocked"],
  ] as const)("a run that %s lifts the block of its interruption's hold only while the receipt names the task's status: %s", async (how, version, status) => {
    const f = await seed("fenced");
    const { task: before, hold } = await readFacts(f);
    await db.update(issues).set({ blockedTransitionAt: new Date(hold.createdAt.getTime() + 300_000) }).where(eq(issues.id, f.issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: "native_session_interrupted", fingerprint: randomUUID(), status: "cancelled", outcome: "cancelled", ownerType: "system",
      nextAction: "The workspace recovery holds this run.", resolvedAt: hold.createdAt, evidence: { runId: f.runId, supersedingRecoveryActionId: f.actionId,
        nativeFailureBlock: { runId: f.runId, statusVersion: Number(before.statusVersion) - (version === "its own" ? 0 : 1) } } });
    if (how === "was saved by a sibling") await savedBySibling(f);
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(after.task.status).toBe(status);
  });

  // The same crash after a person's Stop: the run ends as failed, and nothing goes on by itself.
  it.each(["continues from the last save", "was saved by a sibling"])("a run that a person stopped keeps the block of its interruption's hold when it %s", async how => {
    const f = await seed("fenced");
    const { task: before, hold, run } = await readFacts(f);
    const pressedAt = new Date(hold.createdAt.getTime() - 1_000).toISOString();
    await db.update(heartbeatRuns).set({ resultJson: { ...run.resultJson, personStop: { requestedAt: pressedAt, userId: "responsible-user" } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ blockedTransitionAt: new Date(hold.createdAt.getTime() + 300_000) }).where(eq(issues.id, f.issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: "native_session_interrupted", fingerprint: randomUUID(), status: "cancelled", outcome: "cancelled", ownerType: "system",
      nextAction: "The workspace recovery holds this run.", resolvedAt: hold.createdAt, evidence: { runId: f.runId, supersedingRecoveryActionId: f.actionId,
        nativeFailureBlock: { runId: f.runId, statusVersion: Number(before.statusVersion) } } });
    if (how === "was saved by a sibling") await savedBySibling(f);
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(after.hold.evidence.continuationDelivery, "this hold starts nothing").not.toBe("pending");
    expect(after.task.status).toBe("blocked");
  });

  /** The same crash with everything around it that a person can use: the board's own routes, the sweep and an agent that can run. */
  async function crashWithPerson(stop: "no stop" | "not recorded" | "pending" | "unconfirmed" | "acknowledged" | "no_turn", of: "a later turn" | "the first turn" | "a chat" = "a later turn") {
    const f = await seed("fenced"), { companyId, issueId, agentId, runId } = f, userId = "responsible-user";
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(issues).set({ responsibleUserId: userId, identifier: `D${issueId.slice(0, 6)}-1`, issueNumber: 1,
      ...(of === "a chat" ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) }).where(eq(issues.id, issueId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    const { task: before, hold, run } = await readFacts(f);
    if (of === "the first turn") await db.update(heartbeatRuns).set({ contextSnapshot: {}, issueId: null, nativeIssueId: null }).where(eq(heartbeatRuns.id, f.earlierRunId));
    if (stop !== "no stop") await db.update(heartbeatRuns).set({ resultJson: { ...run.resultJson, personStop: { userId,
      requestedAt: new Date(hold.createdAt.getTime() - 1_000).toISOString(), ...(stop === "not recorded" ? {} : { interrupt: { state: stop } }) } } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ blockedTransitionAt: new Date(hold.createdAt.getTime() + 300_000) }).where(eq(issues.id, issueId));
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_session_interrupted", fingerprint: randomUUID(), status: "cancelled", outcome: "cancelled", ownerType: "system",
      nextAction: "The workspace recovery holds this run.", resolvedAt: hold.createdAt, evidence: { runId, supersedingRecoveryActionId: f.actionId,
        nativeFailureBlock: { runId, statusVersion: Number(before.statusVersion) } } });
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    server.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    server.use(errorHandler);
    const post = async (path: string, body: object) => {
      const response = await request(server).post(`/api/issues/${issueId}${path}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      return response.body as { id: string };
    };
    const servers = [heartbeatService(db), heartbeatService(db)];
    const quiet = async () => {
      for (const server of servers) await server.resumeQueuedRuns();
      for (const server of servers) await server.drainActiveRunExecutions();
      await expect.poll(async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .filter(row => ["queued", "running"].includes(row.status)).length, { timeout: 20_000 }).toBe(0);
    };
    /** Both servers look at the task at the same time, `minutes` from now. */
    const sweep = async (minutes: number) => {
      await Promise.all(servers.map(async heartbeat => {
        await assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, pacing: createAutomaticFollowUpPacing(), now: () => new Date(Date.now() + minutes * 60_000) })
          .checkIssue({ companyId, issueId });
        await deliverReconciledExecutions(db, heartbeat.wakeup);
      }));
      await quiet();
    };
    const ask = (kind: "question" | "card") => issueThreadInteractionService(db).create({ id: issueId, companyId }, { ...(kind === "question"
      ? { kind: "ask_user_questions" as const, payload: { version: 1 as const, questions: [{ id: "scope", prompt: "Which?", selectionMode: "single" as const, required: true,
        options: [{ id: "one", label: "One" }, { id: "all", label: "All" }] }] } }
      : { kind: "request_confirmation" as const, payload: { version: 1 as const, prompt: "Go on?" } }),
      resolverPolicy: "anyone", continuationPolicy: "wake_assignee", sourceRunId: runId } as Parameters<ReturnType<typeof issueThreadInteractionService>["create"]>[1], { agentId });
    const later = async () => (await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`).orderBy(asc(heartbeatRuns.createdAt)))
      .filter(row => row.id !== runId && row.id !== f.earlierRunId);
    /** The finished turns that were given this message or card. */
    const heard = async (id: string) => (await later()).filter(row => row.status === "succeeded" && (row.contextSnapshot?.interactionId === id
      || [row.contextSnapshot?.wakeCommentId, ...(row.contextSnapshot?.wakeCommentIds as string[] | undefined ?? [])].includes(id))).length;
    return { ...f, post, quiet, sweep, ask, later, heard };
  }

  // What the person asks for after the Stop ends it. While the files are still held such a request waits, and only the settling or the sweep can start it.
  it.each((["message", "question", "card"] as const).flatMap(what => (["before", "during", "after"] as const).map(when => ({ what, when }))))(
    "hears a person's $what once that comes $when the settling of a stopped turn's files", async ({ what, when }) => {
      const f = await crashWithPerson("acknowledged");
      const id = what === "message" ? "" : (await f.ask(what)).id;
      const say = async () => what === "message" ? (await f.post("/comments", { body: "Please go on." })).id
        : (await f.post(`/interactions/${id}/${what === "card" ? "accept" : "respond"}`, what === "card" ? {} : { answers: [{ questionId: "scope", optionIds: ["one"] }] }), id);
      let said = when === "before" ? await say() : "";
      if (when === "during") [said] = await Promise.all([say(), settle(f)]); else expect(await settle(f)).toBe(true);
      if (when === "after") said = await say();
      await f.quiet();
      for (const minutes of [20, 60, 600]) await f.sweep(minutes);
      const runs = (await f.later()).map(row => `${row.status} ${row.errorCode ?? ""} ${row.contextSnapshot?.wakeReason}`);
      console.info("heard", what, when, runs);
      if (what === "question" && when === "after") expect(runs.some(run => run.startsWith("succeeded")), "the task goes on and its history has the answer").toBe(true);
      else expect(await f.heard(said), runs.join("; ")).toBe(1);
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId))).filter(row => row.status === "deferred_issue_execution")).toEqual([]);
    }, 90_000);

  it("hears a message that waits in a chat whose later turn a person stopped", async () => {
    const f = await crashWithPerson("acknowledged", "a chat");
    const said = (await f.post("/comments", { body: "Please go on.", clientRequestId: randomUUID() })).id;
    expect(await settle(f)).toBe(true);
    await f.quiet();
    for (const minutes of [20, 60]) await f.sweep(minutes);
    expect(await f.heard(said)).toBe(1);
  }, 90_000);

  // No conversation is saved yet. A start would look for the lost computer and fall, and the person's Retry would repeat that one.
  it("starts nothing for a message that waits in the first turn: Retry of the stopped turn begins anew", async () => {
    const f = await crashWithPerson("acknowledged", "the first turn");
    await f.post("/comments", { body: "Please go on.", clientRequestId: randomUUID() });
    expect(await settle(f)).toBe(true);
    await f.quiet();
    for (const minutes of [20, 60]) await f.sweep(minutes);
    expect(await f.later()).toEqual([]);
    expect((await readFacts(f)).task.status).toBe("blocked");
  }, 90_000);

  it.each([["not recorded", 0], ["pending", 0], ["unconfirmed", 0], ["acknowledged", 0], ["no_turn", 1], ["no stop", 1]] as const)(
    "starts by itself only without a Stop that holds: %s", async (stop, starts) => {
      const f = await crashWithPerson(stop);
      expect(await settle(f)).toBe(true);
      await f.quiet();
      for (const minutes of [20, 60]) await f.sweep(minutes);
      expect((await f.later()).filter(row => row.contextSnapshot?.wakeReason === "issue_continuation_needed" || row.contextSnapshot?.wakeReason === "issue_recovery_action_restored").length).toBe(starts);
      expect((await readFacts(f)).task.status === "blocked").toBe(!starts);
    }, 90_000);

  // An open hold still looks after its run: its own next start knows why a saved conversation can't go on, and tells the person.
  it.each(["continues from the last save", "was saved by a sibling"])("a run that %s leaves the block to its interruption's hold while that one is open", async how => {
    const f = await seed("fenced");
    const { task: before, hold } = await readFacts(f);
    await db.update(issues).set({ blockedTransitionAt: new Date(hold.createdAt.getTime() + 300_000) }).where(eq(issues.id, f.issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: "runner_harness_state_mismatch", fingerprint: randomUUID(), status: "active", ownerType: "system", nextAction: "A new run continues the task.",
      evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId, statusVersion: Number(before.statusVersion) } } });
    if (how === "was saved by a sibling") await savedBySibling(f);
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(after.hold.evidence.continuationDelivery, "this hold starts nothing").not.toBe("pending");
    expect(after.task.status).toBe("blocked");
  });

  // A person answers a blocked task without a move: they write down who unblocks it, or say once more that it is blocked. A hold without a
  // receipt goes by the time of the block, which stays the same.
  it.each([["failed", "a note"], ["user_stop", "a note"], ["failed", "Blocked again"]] as const)(
    "a block that a person has confirmed stays theirs: a run that ended as %s, and %s", async (source, how) => {
      const f = await seed("fenced", source);
      const { task: before } = await readFacts(f);
      const unblockDescriptor = { owner: "board" as const, action: "Wait for the contract." };
      if (how === "Blocked again") await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
        cause: "native_session_interrupted", fingerprint: randomUUID(), status: "cancelled", outcome: "cancelled", ownerType: "system",
        nextAction: "The workspace recovery holds this run.", evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId, statusVersion: Number(before.statusVersion) } } });
      await issueService(db).updateForCompany(f.issueId, f.companyId, { actorUserId: "responsible-user", status: "blocked", ...(how === "a note" ? { unblockDescriptor } : {}) });
      expect(await settle(f)).toBe(true);
      const { task, hold } = await readFacts(f);
      expect(hold).toMatchObject({ status: "resolved", outcome: "restored", evidence: { continuationDelivery: "not_requested" } });
      expect(task).toMatchObject({ status: "blocked", unblockDescriptor: how === "a note" ? unblockDescriptor : null });
    });

  it("control: a failed run's dead-owner hold still asks for an automatic continuation, and the ledger says so", async () => {
    const f = await seed("fenced");
    expect(await settle(f)).toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold!.evidence.continuationDelivery).toBe("pending");
    expect(await ledger(f)).toMatchObject({ label: "Continuation queued", phase: "queued" });
  }, 60_000);

  it.each(["blocked", "todo"] as const)(
    "a person's Stop is settled without an automatic continuation, on a %s task; the person's message continues it", async issueStatus => {
      const f = await seed("fenced", "user_stop", issueStatus);
      const settled = await settle(f);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      console.info("user stop", JSON.stringify({ issueStatus, settled, status: hold!.status, outcome: hold!.outcome,
        continuationDelivery: hold!.evidence.continuationDelivery, task: task!.status, descriptor: task!.unblockDescriptor }));
      // The files are settled and the hold is over, as for any dead owner...
      expect(settled).toBe(true);
      expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
      // ...but nothing asks for a wake: the Stop is the person's, and only the person's next message resumes the task.
      expect(hold!.evidence.continuationDelivery, "no automatic continuation after a Stop").toBe("not_requested");
      // The run ledger must not promise a continuation that will never be delivered: it shows the person's route.
      const shown = await ledger(f);
      console.info("user stop ledger", JSON.stringify(shown));
      expect(shown.label, "no 'Continuation queued' for a Stop").not.toBe("Continuation queued");
      expect(shown.phase).not.toBe("queued");
      expect(shown.nextAction).toContain("message continues it");
      if (issueStatus === "blocked") {
        expect(task!.status, "the block stays; it is not turned into work to start").toBe("blocked");
        expect(task!.unblockDescriptor, "the task names the person's route").toMatchObject({ owner: "board" });
      } else {
        expect(task!.status).toBe("todo");
      }
    }, 60_000);

  it("a person's Stop keeps the last save: the unverified epoch is abandoned with the committed snapshot, not rebound empty", async () => {
    const f = await seed("fenced", "user_stop");
    const before = await readFacts(f);
    expect(before.authority).toMatchObject({ epoch: 3, writerRunId: f.runId, snapshotId: f.snapshotId });
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    // The next message restores the committed snapshot into a new root: the saved-epoch transition ran, the save is kept.
    expect(after.authority).toMatchObject({ epoch: 4, writerRunId: null, snapshotId: f.snapshotId, location: null });
    expect(after.hold.evidence.executionReconciliation).toMatchObject({ providerStopped: true,
      retainedSourceFallback: { abandonedEpoch: 3, snapshotId: f.snapshotId } });
  }, 60_000);

  it("'Interrupt to send': a person's Stop with a message waiting is settled with repair, and the waiting message is not refused", async () => {
    const f = await seed("fenced", "user_stop", "todo");
    // The person's queued message, deferred behind the run that was stopped (what 'Interrupt to send' saves).
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_comment_mentioned", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "board-user", payload: { issueId: f.issueId } }).returning();
    expect(await hasVerifiedWorkspaceRepair(db, (await readFacts(f)).run), "refused before the hold is settled").toBe(false);
    expect(await settle(f)).toBe(true);
    const after = await readFacts(f);
    expect(after.hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(after.hold.evidence.continuationDelivery, "the waiting message continues through normal admission").toBe("not_requested");
    expect(after.hold.evidence.stopRoute, "a message is already waiting: no 'send a message' route").toBeUndefined();
    expect(after.authority, "the saved-epoch transition ran").toMatchObject({ epoch: 4, snapshotId: f.snapshotId });
    expect(await hasVerifiedWorkspaceRepair(db, after.run), "explicit continuation sees the repair: no workspace_repair_required").toBe(true);
    const [still] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(still!.status, "the person's message is left waiting, not consumed or cancelled").toBe("deferred_issue_execution");
  }, 60_000);

  it("guard: an owner boot whose lease is still live keeps the hold waiting", async () => {
    const f = await seed("live");
    expect(await settle(f)).toBe(false);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked" });
    expect(hold!.evidence.retainedSourceFallback).toBeUndefined();
  }, 60_000);

  it("guard: a host copyback's fenced owner boot is not proof; it keeps the hold waiting", async () => {
    const f = await seed("fenced");
    // The run synced files back to the host: a dead boot does not prove its copyback children gone.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run!.runnerProfileJson,
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v1", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(), leaseId: randomUUID(),
        providerLeaseId: "host-sync", remoteCwd: "/work", resourceDisposition: "destroy" } } }).where(eq(heartbeatRuns.id, f.runId));
    expect(await settle(f)).toBe(false);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked" });
    expect((hold!.evidence.retainedSourceFallbackCheck as { reason?: string } | undefined)?.reason).toBe("ownership_busy");
  }, 60_000);
});
