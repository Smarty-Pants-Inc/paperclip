import { type ChildProcess, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, companies, completionContracts, createDb, environmentLeases, environments, heartbeatRuns, issueRecoveryActions,
  issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { handOffAgedNativeTerminalHolds, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recordNativeLocalProcessStop } from "../services/native-local-process-stop.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS, nextNativeTerminalHoldHandOffAt } from "../services/native-runtime/native-terminal-hold.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { loadSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { adoptHistoricalWorkspaceRecoveries } from "../services/workspace-recovery-backfill.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";

const support = await getEmbeddedPostgresTestSupport();

/**
 * The release of a stopped native review whose cancellation the finalizer already committed: no later pass settles
 * the hold of such a run, so whatever the release records stays. The rows are made here; the release, the recovery
 * passes, the stop record and the resume after a stop are the real ones, and the old Runner is a real process.
 */
(support.supported ? describe : describe.skip)("release of a review stopped for a newer version", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const children: ChildProcess[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-superseded-review-stop-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterEach(async () => {
    for (const child of children.splice(0)) await end(child);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.delete(issueRecoveryActions);
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function end(child: ChildProcess) {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
  }

  type Stop = "superseded" | "person" | "failed";

  async function stoppedReview(options: { stop?: Stop; committed?: boolean; acknowledged?: boolean } = {}) {
    const { stop = "superseded", committed = true, acknowledged = true } = options;
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Reviews", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "in_progress", assigneeAgentId: agentId });
    const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
    await once(child, "spawn");
    children.push(child);
    const finishedAt = new Date();
    const nativeCancellation = { schema: "paperclip.native-cancellation.v1", companyId, runId, issueId, scope: "run",
      reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
      intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() };
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment",
      triggerDetail: "system", runtimeMode: "native", nativeIssueId: issueId, issueId, driverKind: "codex",
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, contextSnapshot: { issueId, taskId: issueId },
      processPid: child.pid!, processStartedAt: new Date(finishedAt.getTime() - 60_000),
      ...(stop === "failed" ? { status: "failed", errorCode: "provider_failed" }
        : { status: "cancelled", errorCode: stop === "superseded" ? "github_review_superseded" : "cancelled",
          resultJson: { ...(acknowledged ? { nativeCancellation } : {}), cancellation: { source: stop === "superseded" ? "control_plane" : "operator", expected: true,
            reason: "Stopped", recordedAt: finishedAt.toISOString(), initiator: { type: stop === "superseded" ? "system" : "user" } },
          ...(stop === "person" ? { cancelledByActorType: "user", cancelledByUserId: "reviewer-owner" } : {}) } }) }).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: finishedAt }).where(eq(issues.id, issueId));
    let resultId: string | null = null;
    if (committed) {
      const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
        schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(), createdByActorType: "system",
        createdByActorId: "test" }).returning();
      await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, runId));
      const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract!.id,
        serverFingerprint: runId, schemaStatus: "accepted", canonicalSha256: randomUUID(),
        resultJson: { terminal: { runTerminalState: "cancelled", turnTerminalState: "cancelled" } } }).returning();
      resultId = result!.id;
    }
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: committed ? "committed" : "observed", resultId });
    /** The newer version's review, saved behind the stopped one. */
    const [newer] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId, _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_assigned" } } }).returning();

    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const row = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const promoted: string[] = [];
    /** The real release under the real task lock; what it would promote is only noted. */
    const release = () => createPostgresWakeQueueAdapter(db, { resolveSessionBeforeForWakeup: async () => null,
      buildExplicitResumeSessionOverride: async () => null } as never)
      .withIssueExecutionLock({ companyId, runId, now: new Date() }, async () => {
        promoted.push(newer!.id);
        return { outcome: { kind: "released" }, postCommitEffects: [] } as never;
      });
    const runnerStops = async () => {
      await end(child);
      const stopped = await row();
      await db.transaction(async tx => {
        expect(await recordNativeLocalProcessStop(tx as unknown as typeof db, stopped)).toBe(true);
        await tx.update(heartbeatRuns).set({ processPid: null, processStartedAt: null }).where(eq(heartbeatRuns.id, runId));
      });
    };
    const resume = async () => heartbeatService(db).resumeRemoteStopComments(await row());
    const blockedChanges = async () => (await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.updated")))).filter(entry => entry.details?.status === "blocked");
    return { companyId, agentId, issueId, runId, run: run!, child, holds, task, release, promoted, runnerStops, resume, blockedChanges,
      blocker: () => getExecutionBlocker(db, companyId, issueId) };
  }

  it("records no hold once the old Runner is proven stopped, and lets the newer review go", async () => {
    const f = await stoppedReview();
    await f.runnerStops();
    await f.release();
    expect(await f.holds()).toEqual([]);
    expect((await f.task()).status).toBe("in_progress");
    expect(await f.blockedChanges()).toEqual([]);
    expect(f.promoted).toHaveLength(1);
  });

  it.each([true, false])("holds the task for the system, not the board, until the event that proves the stop (Stop acknowledged: %s)", async acknowledged => {
    const f = await stoppedReview({ acknowledged });
    await f.release();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "system" })]);
    expect((await f.task()).status).toBe("in_progress");
    expect(f.promoted).toEqual([]);
    // A resume that comes while the Runner still lives proves nothing.
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "system" })]);
    await f.runnerStops();
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "resolved", outcome: "cancelled", ownerType: "system" })]);
    expect(await f.blocker()).toBeNull();
    expect((await f.task()).status).toBe("in_progress");
    expect(await f.blockedChanges()).toEqual([]);
  });

  // The sandbox of a stopped review was kept for its files, and its stop is confirmed minutes later. The save of the files can stand on the
  // hold of the review itself. Nothing but the end of that save looks at the hold afterwards.
  it.each([
    ["alone", ["stop"]], ["with a save that ends after the stop", ["adopt", "stop", "save"]], ["with a save that ended before the stop", ["adopt", "save", "stop"]],
  ] as const)("lets the newer review go when the stop of its sandbox is confirmed late: the hold stands %s", async (_how, order) => {
    const f = await stoppedReview();
    await end(f.child);
    await db.update(heartbeatRuns).set({ processPid: null, processStartedAt: null }).where(eq(heartbeatRuns.id, f.runId));
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${f.runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId, environmentId: environment!.id,
      provider: "sandbox-test", providerLeaseId: randomUUID(), status: "pending_cleanup", cleanupStatus: "failed", failureReason: "sandbox_stop_pending",
      leasePolicy: "retain_on_failure", releasedAt: new Date(), metadata: { driver: "sandbox" } }).returning();
    await f.release();
    const [hold] = await f.holds();
    expect(hold).toMatchObject({ status: "active", ownerType: "system", fingerprint: `native-continuation:${f.runId}` });
    const source = { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: hold!.id };
    const steps = {
      adopt: async () => {
        await adoptHistoricalWorkspaceRecoveries(db);
        expect(await loadSystemRecovery(db, source)).toMatchObject({ state: "scheduled", attempts: 0, nextAttemptAt: null });
      },
      save: async () => {
        const saving = (await loadSystemRecovery(db, source))!;
        expect(await updateSystemRecovery(db, source, saving, { ...saving, revision: saving.revision + 1, attempts: 1, phase: "reconcile_effects", state: "complete" })).toBe(true);
      },
      stop: () => db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", failureReason: null, metadata: { ...lease!.metadata,
        remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id)),
    };
    for (const step of order) {
      expect(await f.blocker(), `held before: ${step}`).not.toBeNull();
      await steps[step]();
      // The cleanup's pass and the end of a save both do this.
      await f.resume();
    }
    expect(await f.holds()).toEqual([expect.objectContaining({ id: hold!.id, status: "resolved", outcome: "cancelled", ownerType: "system" })]);
    expect(await f.blocker()).toBeNull();
    expect((await f.task()).status).toBe("in_progress");
  });

  it("clears a hold that the recovery pass had already closed for replay", async () => {
    const f = await stoppedReview({ committed: false });
    await f.release();
    await settleUnrecoverableExecutions(db, new Date());
    expect(await f.blocker()).not.toBeNull();
    await f.runnerStops();
    await f.resume();
    expect(await f.blocker()).toBeNull();
    expect((await f.task()).status).toBe("in_progress");
  });

  it("keeps a Blocked status that the hold of an earlier release has no receipt for, however close in time", async () => {
    const f = await stoppedReview();
    await f.runnerStops();
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(), executionRunId: null, checkoutRunId: null })
      .where(eq(issues.id, f.issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: f.agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${f.runId}`, nextAction: "The run stopped before it finished.",
      evidence: { runId: f.runId, originalFailureCode: "github_review_superseded" } });
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "resolved", outcome: "cancelled", ownerType: "system" })]);
    expect((await f.task()).status).toBe("blocked");
  });

  it("also clears the board's hold, and the Blocked status, that an earlier release left", async () => {
    const f = await stoppedReview();
    await f.runnerStops();
    const [task] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(), executionRunId: null, checkoutRunId: null })
      .where(eq(issues.id, f.issueId)).returning();
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: f.agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${f.runId}`, nextAction: "The run stopped before it finished.",
      evidence: { runId: f.runId, originalFailureCode: "github_review_superseded",
        nativeFailureBlock: { runId: f.runId, statusVersion: task!.statusVersion } } });
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "resolved", outcome: "cancelled", ownerType: "system" })]);
    expect(await f.blocker()).toBeNull();
    expect((await f.task()).status).toBe("todo");
  });

  it.each([true, false])("control: starts no second writer while the stop cannot be proven (cancellation committed: %s)", async committed => {
    const f = await stoppedReview({ committed });
    await f.release();
    const later = new Date(Date.now() + 2 * NATIVE_TERMINAL_HOLD_HANDOFF_MS);
    await settleUnrecoverableExecutions(db, later);
    await handOffAgedNativeTerminalHolds(db, later);
    await f.resume();
    await f.release();
    expect(await f.blocker()).not.toBeNull();
    expect(f.promoted).toEqual([]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId))).toHaveLength(1);
  });

  it("is due for the board 30 minutes after it was recorded, once, and only while its task still waits for it", async () => {
    const f = await stoppedReview();
    await f.release();
    const [hold] = await f.holds();
    const due = hold!.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS;
    expect(await nextNativeTerminalHoldHandOffAt(db)).toBe(due);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    expect(await nextNativeTerminalHoldHandOffAt(db)).toBeNull();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await handOffAgedNativeTerminalHolds(db, new Date(due));
    expect(await f.holds()).toEqual([expect.objectContaining({ id: hold!.id, status: "active", ownerType: "board" })]);
    expect(await nextNativeTerminalHoldHandOffAt(db)).toBeNull();
    expect(await f.blocker()).not.toBeNull();
    await f.runnerStops();
    await f.resume();
    expect(await f.blocker()).toBeNull();
  });

  it("control: a person's Stop leaves no hold and no status change, and promotes nothing", async () => {
    const f = await stoppedReview({ stop: "person" });
    await f.release();
    expect(await f.holds()).toEqual([]);
    expect((await f.task()).status).toBe("in_progress");
    expect(f.promoted).toEqual([]);
  });

  it("control: a review that really failed is held and Blocked, also after its Runner stopped", async () => {
    const f = await stoppedReview({ stop: "failed", committed: false });
    await f.runnerStops();
    await f.release();
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ status: "active", ownerType: "system" })]);
    expect((await f.task()).status).toBe("blocked");
    expect(f.promoted).toEqual([]);
  });

  it("control: files of the old run that are still being saved keep their own hold", async () => {
    const f = await stoppedReview();
    const evidence = { runId: f.runId, workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" },
      systemRecovery: { state: "running", sourceRunId: f.runId } };
    const [files] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", status: "active", ownerType: "system", returnOwnerAgentId: f.agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${f.runId}`,
      nextAction: "Saving the run's files.", evidence }).returning();
    await f.runnerStops();
    await f.release();
    await f.resume();
    expect(await f.holds()).toEqual([expect.objectContaining({ id: files!.id, status: "active", ownerType: "system",
      evidence: expect.objectContaining(evidence) })]);
    expect(await f.blocker()).not.toBeNull();
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId))).toHaveLength(1);
  });
});
