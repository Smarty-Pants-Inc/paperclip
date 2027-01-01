// Fork: a later attempt prevents applying an accepted result, not preserving its files.
import { randomUUID } from "node:crypto";
import { matchesUnrecoveredFilesNotice, UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb,
  environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, issueQuestionResponseDeliveries, issueThreadInteractions, nativeRunFinalizations, nativeRunResults, workspaceOperations } from "@paperclipai/db";
import { getStorageService } from "../storage/index.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { savedRunCurrent } from "./saved-receipt-authority.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { heartbeatService } from "./heartbeat.js";
import { createHeartbeatRunPreparation, type WakeupOptions } from "./heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "./heartbeat/run-state.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { sayWhatFilesTheTurnHas } from "./last-save-notice.fork.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";
import { readFreshWorkspaceReadiness, verifyRetryWorkspace } from "./fresh-workspace-continuation.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";
import { instanceSettingsService } from "./instance-settings.js";
import { issueThreadInteractionService } from "./issue-thread-interactions.js";
import { questionResponseDeliveryService } from "./question-response-delivery.js";
import { requestTaskRetry } from "./task-retry.js";
import { retryMetRefusedConversation } from "./saved-conversation-refused.fork.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { recoveryService } from "./recovery/service.js";
import { saveNextRetryLeaves } from "./remote-workspace-snapshot-storage.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { canResumePreservedResultFinalization, resumePreservedResultFinalization } from "./preserved-result-finalization.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { hasVerifiedWorkspaceRepair, verifiedWorkspaceRepairReceipt } from "./workspace-recovery-receipt.js";

const exhausted = "native_workspace_sync_out_retry_exhausted";
const reconciled = "native_continuation_requires_reconciliation";

describe("continuing a chat after its saved result was overtaken", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("saved-result-overtaken-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function seed(options: {
    newest?: boolean; missing?: boolean; pending?: boolean; advanced?: boolean;
    unreconciled?: boolean; busy?: boolean; committed?: boolean; legacyLast?: boolean;
    cancelledResult?: boolean; task?: boolean; noBaseline?: boolean; shared?: boolean; noProjection?: boolean;
  } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    const a = randomUUID(), b = randomUUID(), c = randomUUID(), resultId = randomUUID(), contractId = randomUUID();
    const now = Date.now(), at = (n: number) => new Date(now - (60 - n) * 60_000);
    const providerLeaseId = randomUUID(), remoteCwd = `/workspaces/${workspaceId}`;
    const issueScope = { companyId, issueId }, scope = { ...issueScope, agentId };
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, createdAt: at(0), updatedAt: at(0) });
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `REC${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", role: "engineer", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep this chat", status: "blocked", assigneeAgentId: agentId,
      responsibleUserId: userId, createdByUserId: userId, blockedTransitionAt: at(4),
      ...(!options.task ? { conversationUserId: userId, conversationAgentId: agentId, conversationState: "active" as const, scope: "chat" as const,
        ...(!options.shared ? { visibility: "private", privacyRootIssueId: issueId } : {}) } : {}) });
    // Occupy the only executor slot on unrelated work. These tests end at admission, not provider launch.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: at(0) });
    await db.insert(completionContracts).values({ ...issueScope, id: contractId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "shared_workspace",
      strategyType: "task_directory", name: "Chat directory", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const common = { ...scope, responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId, conversationSessionGeneration: 0 }, invocationSource: "on_demand" };
    const disposition = options.cancelledResult ? "needs_review" : "done";
    const terminal = { terminal: { runTerminalState: options.cancelledResult ? "cancelled" : "succeeded",
      turnTerminalState: options.cancelledResult ? "cancelled" : "completed", reportedWorkDisposition: disposition },
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: disposition, summary: "The saved answer about the orchard." } };
    // By default the recovery after A reuses A's own committed files at the next epoch.
    // The failed restore writes neither an archive nor a remote_workspace_restore receipt.
    const originalSnapshotId = randomUUID(), pluginId = randomUUID();
    async function failed(id: string, n: number) {
      const first = id === a, epoch = 200 + n, generation = options.advanced ? epoch : 200;
      const pending = first ? options.pending : options.unreconciled;
      const cause = first ? exhausted : reconciled;
      const actionId = randomUUID(), operationId = randomUUID(), saveId = randomUUID();
      const snapshotId = generation === 200 ? originalSnapshotId : randomUUID();
      const lease = { id: randomUUID(), companyId, heartbeatRunId: id, provider: "boat", providerLeaseId };
      const sha256 = (generation === 200 ? "a" : "b").repeat(64);
      const reference = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: lease.id, providerLeaseId,
        remoteCwd, state: "saved", epoch, snapshotId };
      await db.insert(heartbeatRuns).values({ ...common, id, runtimeMode: "native", nativeIssueId: issueId, status: "failed",
        startedAt: at(2 + n * 10), createdAt: at(1 + n * 10), finishedAt: at(4 + n * 10), nativePhase: "terminal_failure",
        errorCode: cause, error: cause, completionContractId: first ? contractId : null, completionContractSha256: first ? contractId : null,
        runnerProfileJson: { remoteWorkspace: reference, ...(options.cancelledResult ? { nativeResourceDisposition: "destroy" } : {}) },
        resultJson: first ? options.noProjection ? {} : { prpRunTerminalState: terminal.terminal.runTerminalState } : { workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [lease.id] } } });
      if (first) {
        const turnId = randomUUID(), canonicalSha256 = `sha256:${nativeSha256({ ...terminal, turnId })}`;
        const serverFingerprint = `sha256:${nativeSha256({ runId: id, completionContractSha256: contractId, canonicalSha256 })}`;
        await db.insert(nativeRunResults).values({ ...issueScope, runId: id, id: resultId, completionContractId: contractId,
          turnId, serverFingerprint, schemaStatus: "accepted", canonicalSha256, resultJson: terminal });
      }
      await db.insert(nativeRunFinalizations).values({ ...issueScope, runId: id, phase: "terminal_failure", failureCode: cause,
        resultId: first ? resultId : null, failureDetail: first ? { workspaceFinalizeAttempt: 3, originalFailureCode: "native_workspace_sync_out_failed" } : {},
        recoveryState: "blocked", attempt: first ? 1 : 0 });
      const releasedAt = at(8 + n * 10);
      const stop = remoteTerminationReceipt(lease, { providerLeaseId, state: "stopped" });
      await db.insert(environmentLeases).values({ ...lease, issueId, executionWorkspaceId: workspaceId,
        status: first && !options.newest ? "expired" : "released", leasePolicy: "reuse_by_environment", acquiredAt: at(2 + n * 10), releasedAt,
        cleanupStatus: "success", metadata: { remoteExecutionTermination: stop, driver: "sandbox", pluginId, sandboxProviderPlugin: true,
          sandboxStopAndRetainReceipt: { ...stop, schema: "paperclip.sandbox-stop-and-retain-receipt.v1", pluginId,
            method: "environmentStopLease", requestId: randomUUID() } } });
      const op = { ...issueScope, heartbeatRunId: id, executionWorkspaceId: workspaceId, status: "succeeded", finishedAt: at(7 + n * 10) };
      await db.insert(workspaceOperations).values([
        ...(first || options.advanced ? [{ ...op, id: saveId, phase: "remote_workspace_snapshot",
          metadata: { boundary: "final", snapshotId, epoch, generation, sha256 } }] : []),
        { ...op, id: operationId, phase: "workspace_recovery", status: first && options.missing ? "failed" : "succeeded",
          metadata: { recoveryActionId: actionId, storage: "remote_workspace", leaseId: lease.id, providerLeaseId, epoch, snapshotId, generation, sha256 } },
        { ...op, executionWorkspaceId: null, phase: "workspace_finalize", metadata: { owningService: "workspace_recovery", preservationOperationIds: [operationId] } },
      ]);
      if (first || options.advanced) await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceRunId: id, sourceOperationId: saveId, generation, epoch, status: first && options.advanced ? "superseded" : "committed",
        objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256, byteSize: 100,
        key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
      // The store has it: a Retry is promised the last save only then.
      if (first || options.advanced) await getStorageService().putFile({ companyId, namespace: "workspace-snapshots", originalFilename: null,
        objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, contentType: "application/octet-stream", body: Buffer.alloc(100) });
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch,
        dirty: false, source: { kind: "empty" }, location: null, snapshotId, writerRunId: null },
        ...(!first && !options.advanced && !options.noBaseline && !pending ? { remoteWorkspaceUnchangedBaseline: {
          schema: "paperclip.remote-workspace-unchanged-baseline.v1", epoch, runId: id, snapshotId, releasedAt: releasedAt.toISOString() } } : {}) }
      }).where(eq(executionWorkspaces.id, workspaceId));
      const system = { ...createSystemRecovery(id), state: "complete", phase: "reconcile_effects", attempts: 1,
        preservationOperationIds: [operationId] };
      const evidence = { runId: id, originalFailureCode: cause, systemRecovery: system, workspaceRecovery: {
        schema: "paperclip.workspace-recovery.v1", runId: id, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] },
        ...(!first ? { workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [lease.id] },
          automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId: id, actionOutcome: "unknown" } } : {}) };
      await db.insert(issueRecoveryActions).values({ companyId, id: actionId, sourceIssueId: issueId, kind: "active_run_watchdog",
        returnOwnerAgentId: agentId, ownerType: "system", cause, fingerprint: `native-${first ? "workspace" : "continuation"}:${id}`,
        status: first ? "active" : "resolved", outcome: first ? null : "blocked", createdAt: at(5 + n * 10), resolvedAt: first ? null : at(8 + n * 10),
        nextAction: "Recover the saved workspace.", evidence: pending
          ? { ...evidence, systemRecovery: { ...system, state: "running" }, workspaceRecovery: { ...evidence.workspaceRecovery, status: "recovering" } } : evidence });
      return { actionId, operationId, snapshotId, evidence };
    }
    const source = await failed(a, 0);
    if (!options.newest) {
      await db.insert(heartbeatRuns).values({ ...common, id: b, status: "cancelled", errorCode: "execution_reconciliation_required",
        runtimeMode: "legacy", retryOfRunId: a, createdAt: at(3), finishedAt: at(6),
        resultJson: { executionWait: { issueId, recoveryActionId: source.actionId } } });
      await failed(c, 1);
      if (options.legacyLast) await db.insert(heartbeatRuns).values({ ...common, runtimeMode: "legacy", status: "cancelled",
        errorCode: "issue_not_in_progress", createdAt: at(25), finishedAt: at(26) });
      if (options.committed) {
        const latest = randomUUID();
        await db.insert(heartbeatRuns).values({ ...common, id: latest, runtimeMode: "native", nativeIssueId: issueId, status: "succeeded",
          createdAt: at(22), startedAt: at(23), finishedAt: at(24), nativePhase: "committed" });
        await db.insert(nativeRunFinalizations).values({ ...issueScope, runId: latest, phase: "committed" });
      }
    }
    if (options.busy) {
      await db.insert(issueThreadInteractions).values(Array.from({ length: 7 }, (_, i) => ({ ...issueScope,
        requestedResolverPolicy: "human_only" as const, effectiveResolverPolicy: "human_only" as const,
        kind: "ask_user_questions", status: "pending", createdAt: at(0), addresseeUserId: userId, payload: { version: 1 as const, questions: [{ id: `q${i}`,
          prompt: `Tree ${i}?`, selectionMode: "single" as const, required: true, options: [{ id: "cedar", label: "Cedar" }, { id: "pine", label: "Pine" }] }] } })));
      await db.insert(heartbeatRuns).values(Array.from({ length: 12 }, () => ({ companyId, agentId, status: "queued" })));
    }
    const heartbeat = heartbeatService(db);
    const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId),
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)).orderBy(asc(agentWakeupRequests.requestedAt));
    const coordinator = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, a)).then(rows => rows[0]!);
    const recover = () => db.update(issueRecoveryActions).set({ evidence: source.evidence }).where(eq(issueRecoveryActions.id, source.actionId));
    async function comment(body: string) {
      const [note] = await db.insert(issueComments).values({ ...issueScope, authorType: "user", authorUserId: userId, body }).returning();
      return note!.id;
    }
    async function send(body: string, parked = false, prior: string[] = []) {
      const id = await comment(body);
      const payload = { issueId, commentId: id };
      const contextSnapshot = { ...payload, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: id,
        wakeCommentIds: [...prior, id] };
      const request = { companyId, agentId, source: "on_demand" as const, triggerDetail: "manual" as const, reason: "issue_commented",
        requestedByActorType: "user" as const, requestedByActorId: userId };
      if (parked) await db.insert(agentWakeupRequests).values({ ...request, status: "deferred_issue_execution", updatedAt: at(30),
        payload: { ...payload, _paperclipWakeContext: contextSnapshot, executionWait: { reason: "finalizing_saved_result",
          recoveryActionId: source.actionId, message: "Paperclip is finishing the saved result." } } });
      else await heartbeat.wakeup(agentId, { ...request, payload, contextSnapshot });
      return id;
    }
    async function answer(resolver: string = userId) {
      const cards = issueThreadInteractionService(db), issue = { id: issueId, companyId };
      const card = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: a,
        payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
          options: [{ id: "cedar", label: "Cedar" }, { id: "pine", label: "Pine" }] }] } }, { agentId, runId: a });
      await cards.answerQuestions(issue, card.id, { answers: [{ questionId: "tree", optionIds: ["cedar"] }] }, { userId: resolver });
      const service = questionResponseDeliveryService(db, { heartbeat });
      await service.deliver(card.id);
      await service.deliver(card.id);
      return card.id;
    }
    async function retry() {
      const request = await requestTaskRetry({ db, ...issueScope, actorSource: "session", actorId: userId,
        idempotencyKey: randomUUID(), observedRunId: options.newest ? a : c });
      expect(request.accepted).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, request.requestId!);
    }
    const sweep = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: err => { throw err; } });
    return { ...scope, workspaceId, a, b, c, source, terminal, userId, heartbeat, resultId, coordinator, successors, wakes, comment, send, answer, retry, sweep, recover };
  }

  async function expectOne(f: Awaited<ReturnType<typeof seed>>) {
    const runs = await f.successors();
    const waits = (await f.wakes()).map(w => [w.status, w.reason, w.payload?.executionWait]);
    expect(runs, JSON.stringify(waits)).toHaveLength(1);
    expect(runs[0]?.responsibleUserId).toBe(f.userId);
    expect(await f.coordinator()).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_superseded", resultId: f.resultId });
    expect((await db.select().from(nativeRunResults).where(eq(nativeRunResults.id, f.resultId)))[0]?.resultJson).toEqual(f.terminal);
    return runs[0]!;
  }

  it.each([false, true])("hands recovered files back on a cancelled turn (missing run projection: %s)", async noProjection => {
    const f = await seed({ newest: true, task: true, cancelledResult: true, noProjection });
    // Compare PostgreSQL's own JSONB bytes, including every field of the
    // accepted result and every projection key except the existing write fence.
    const evidence = async () => (await db.select({
      accepted: sql<string>`to_jsonb(${nativeRunResults})::text`, digest: nativeRunResults.canonicalSha256,
      resultId: nativeRunFinalizations.resultId,
      projection: sql<string>`(${heartbeatRuns.resultJson} - 'freshContinuationSupersededAt')::text`,
      fence: sql<string | null>`${heartbeatRuns.resultJson}->>'freshContinuationSupersededAt'`,
    }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, f.companyId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id))).innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, f.companyId),
      eq(nativeRunResults.runId, heartbeatRuns.id), eq(nativeRunResults.id, f.resultId)))
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.a))))[0]!;
    const before = await evidence();
    expect(before).toMatchObject({ resultId: f.resultId, fence: null });
    const seen: string[] = [];
    await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db), async run => {
      seen.push(run.id);
    }) ?? []);
    expect(seen).toContain(f.a);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.source.actionId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored", evidence: {
      freshContinuation: { trigger: "held_recovery", sourceRunId: f.a }, continuationDelivery: "pending" } });
    const after = await evidence();
    expect(after.fence).toEqual(expect.any(String));
    expect(after).toEqual({ ...before, fence: (hold!.evidence.freshContinuation as { recordedAt: string }).recordedAt });
  });

  it.each(["message", "answer", "Retry", "message with seven pending questions", "message after a later snapshot"])(
    "admits the person's %s at arrival without a second turn on the next pass", async kind => {
    const f = await seed({ busy: kind.includes("seven"), advanced: kind.includes("later") });
    const [original] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.a));
    expect(await verifiedWorkspaceRepairReceipt(db, original!)).toBeNull();
    const [latest] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.c));
    expect(await hasVerifiedWorkspaceRepair(db, latest!)).toBe(true);
    expect(await canResumePreservedResultFinalization(db, f.companyId, f.a, "pending")).toBe(false);
    const sent = kind === "Retry" ? await f.retry() : kind === "answer" ? await f.answer() : await f.send("Continue the orchard plan");
    const next = await expectOne(f);
    if (sent) expect(JSON.stringify(next.contextSnapshot)).toContain(sent);
    await f.sweep();
    expect((await expectOne(f)).id).toBe(next.id);
    if (kind === "answer") {
      const checked = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId,
        runId: next.id, expectedStatus: "queued", now: new Date() });
      expect(checked, checked.outcome === "cancelled" ? checked.reason : "answer admission").toMatchObject({ outcome: "not_stale" });
    }
  }, 60_000);

  it("an overtaken save preserves verified current copy-back outside the task's own directory", async () => {
    const f = await seed({ newest: true });
    const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Workspace owner" }).returning();
    await db.update(executionWorkspaces).set({ sourceIssueId: other!.id }).where(eq(executionWorkspaces.id, f.workspaceId));
    await db.insert(heartbeatRuns).values({ id: f.b, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      contextSnapshot: { issueId: f.issueId }, status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: new Date() });
    const [a] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.a));
    expect(await verifiedWorkspaceRepairReceipt(db, a!)).toBe(f.source.operationId);
    await f.send("Use the saved files");
    expect(await f.successors()).toHaveLength(1);
  });

  it("an overtaken save preserves a person's Retry with a recovery snapshot", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ retryOfRunId: f.a }).where(eq(heartbeatRuns.id, f.c));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, f.a));
    const prefix = `${f.companyId}/workspace-recovery/${f.a}/${lease!.id}/`;
    const file = (sha256: string, suffix: string) => ({ sha256, objectKey: prefix + sha256 + suffix, byteSize: 42 });
    await db.update(workspaceOperations).set({ phase: "workspace_recovery_snapshot", metadata: {
      schema: "paperclip.workspace-recovery-snapshot.v1", recoveryActionId: f.source.actionId, leaseId: lease!.id,
      providerLeaseId: lease!.providerLeaseId, archive: file("a".repeat(64), ".tar"), manifest: file("b".repeat(64), ".jsonl"),
    } }).where(eq(workspaceOperations.id, f.source.operationId));
    await f.retry();
    expect(await f.successors(), JSON.stringify((await f.wakes()).map(w => w.payload?.executionWait))).toHaveLength(1);
  });

  /** The later writer C has spent its tries to save its files and still holds the task's folder. */
  async function laterWriterSpent(held: boolean, place: boolean) {
    const f = await seed();
    if (!held) await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(),
      evidence: { ...f.source.evidence, executionReconciliation: { state: "complete" } } }).where(eq(issueRecoveryActions.id, f.source.actionId));
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.cause, reconciled)));
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
      systemRecovery: { ...createSystemRecovery(f.c), state: "exhausted", phase: "preserve_files", attempts: 6, retriesUsed: 5,
        failure: { code: "source_unavailable", retryClass: "use_alternative_strategy", evidenceFingerprint: "c".repeat(64) } },
      workspaceRecovery: { ...f.source.evidence.workspaceRecovery, runId: f.c, status: "blocked" },
    } }).where(eq(issueRecoveryActions.id, hold!.id));
    await db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{remoteWorkspace,state}', '"prepared"'::jsonb)` }).where(eq(heartbeatRuns.id, f.c));
    await db.update(workspaceOperations).set({ status: "failed" }).where(eq(workspaceOperations.heartbeatRunId, f.c));
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(jsonb_set(${executionWorkspaces.metadata} - 'remoteWorkspaceUnchangedBaseline',
      '{remoteWorkspace,dirty}', 'true'::jsonb), '{remoteWorkspace,writerRunId}', to_jsonb(${f.c}::text))` }).where(eq(executionWorkspaces.id, f.workspaceId));
    if (place) {
      const [writer] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.c));
      const { leaseId, providerLeaseId, remoteCwd } = writer!.profile!.remoteWorkspace as Record<string, string>;
      await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,location}',
        ${JSON.stringify({ environmentId: randomUUID(), leaseId, providerLeaseId, remoteCwd })}::jsonb)` }).where(eq(executionWorkspaces.id, f.workspaceId));
    }
    return f;
  }

  it.each([[true, false], [false, false], [true, true], [false, true]])("an overtaken save preserves Retry when the later writer spent its save budget (earlier hold: %s, its box is known: %s)", async (held, place) => {
    const f = await laterWriterSpent(held, place);
    await f.retry();
    const runs = await f.successors();
    expect(runs, JSON.stringify((await f.wakes()).map(w => w.payload?.executionWait))).toHaveLength(1);
    const [folder] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    if (place) {
      // The Retry goes on in the task's own folder, from its last save. The later writer's files are given up and stay in their box.
      expect(runs[0]!.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: f.c });
      expect(runs[0]!.contextSnapshot?.explicitUserContinuation).not.toHaveProperty("readiness");
      expect(folder?.metadata?.remoteWorkspace).toMatchObject({ dirty: false, writerRunId: null });
      expect(folder?.metadata?.remoteWorkspaceAbandonedEpochs).toEqual([expect.objectContaining({ runId: f.c })]);
    } else {
      // Files whose box nobody can name cannot be given up: the folder stays theirs.
      expect(runs[0]!.contextSnapshot?.explicitUserContinuation).toMatchObject({ readiness: { mode: "fresh_isolated_workspace", sourceRunId: f.c } });
      expect(folder?.metadata?.remoteWorkspace).toMatchObject({ dirty: true, writerRunId: f.c });
    }
  });

  // What the failed start itself says about the task's own folder counts for a Retry that is let go here as for one that had nothing to wait
  // for (`retry-keeps-task-folder`). In the first case that start still holds the folder. In the others nobody does: its hold has ended.
  it.each([
    ["it holds the folder, and its files are given up", null, true],
    ["it worked in another folder", { remoteWorkspace: { workspaceId: randomUUID() } }, false],
    ["its files were saved the older way", { nativeWorkspaceSync: { state: "prepared" } }, false],
    ["its files need a repair", { remoteWorkspace: { epoch: 1 } }, false],
  ] as const)("takes the task's own folder at Retry only if the failed start allows it: %s", async (_what, says, own) => {
    const f = await laterWriterSpent(false, true);
    const [writer] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.c));
    const reference = writer!.profile!.remoteWorkspace as { epoch: number; snapshotId: string } & Record<"workspaceId" | "leaseId" | "providerLeaseId" | "remoteCwd", string>;
    const [folder] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    const { location } = (folder!.metadata as { remoteWorkspace: { location: { environmentId: string; leaseId: string; providerLeaseId: string; remoteCwd: string } } }).remoteWorkspace;
    if (says) await db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: f.companyId, workspaceId: f.workspaceId, runId: f.c, epoch: reference.epoch,
      snapshotId: reference.snapshotId, location }));
    if (says) await db.update(heartbeatRuns).set({ runnerProfileJson: { ...writer!.profile, ...says,
      remoteWorkspace: { ...reference, ...("remoteWorkspace" in says ? says.remoteWorkspace : {}) } } }).where(eq(heartbeatRuns.id, f.c));
    await f.retry();
    const [run] = await f.successors();
    expect(run, JSON.stringify((await f.wakes()).map(w => w.payload?.executionWait))).toBeDefined();
    const chosen = run!.contextSnapshot?.explicitUserContinuation;
    if (own) expect(chosen).not.toHaveProperty("readiness");
    else expect(chosen).toMatchObject({ previousRunId: f.c, readiness: { mode: "fresh_isolated_workspace", sourceRunId: f.c } });
    // The start that prepares the folder decides alike.
    const prepared = await readFreshWorkspaceReadiness(db as never, run!);
    if (own) expect(prepared).toBeNull(); else expect(prepared).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: f.c });
  }, 60_000);

  // One failed start still holds the task's folder, and its save was given up. Its own late save lands between Retry's look at the folder and
  // the step that gives the files up. That step then gives nothing up. The Retry must not go on in a folder that the writer still holds: it
  // looks again, and gives up what is left after that save. (With an earlier result, as in the other cases, the folder is locked before the look.)
  it("lets Retry go only once the failed start's hold on the folder has ended", async () => {
    const f = await seed({ newest: true, missing: true });
    await db.update(nativeRunFinalizations).set({ resultId: null }).where(eq(nativeRunFinalizations.runId, f.a));
    await db.delete(nativeRunResults).where(eq(nativeRunResults.runId, f.a));
    await db.update(issueRecoveryActions).set({ evidence: { ...f.source.evidence, systemRecovery: { ...f.source.evidence.systemRecovery, state: "exhausted",
      phase: "preserve_files", attempts: 6, retriesUsed: 5, preservationOperationIds: [],
      failure: { code: "export_interrupted", retryClass: "retry_transient", evidenceFingerprint: "e".repeat(64) } },
      workspaceRecovery: { ...f.source.evidence.workspaceRecovery, status: "blocked" } } }).where(eq(issueRecoveryActions.id, f.source.actionId));
    await db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{remoteWorkspace,state}', '"prepared"'::jsonb)` }).where(eq(heartbeatRuns.id, f.a));
    const [writer] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.a));
    const { leaseId, providerLeaseId, remoteCwd } = writer!.profile!.remoteWorkspace as Record<string, string>;
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace}', (${executionWorkspaces.metadata}->'remoteWorkspace')
      || ${JSON.stringify({ dirty: true, writerRunId: f.a, location: { environmentId: randomUUID(), leaseId, providerLeaseId, remoteCwd } })}::jsonb)` })
      .where(eq(executionWorkspaces.id, f.workspaceId));
    const folder = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId)))[0]!;
    const { remoteWorkspace } = (await folder()).metadata as { remoteWorkspace: { snapshotId: string } };
    const [old] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, remoteWorkspace.snapshotId));
    const [work] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, old!.sourceOperationId!));
    const snapshotId = randomUUID(), operationId = randomUUID(), objectKey = old!.objectKey!.replace(old!.id, snapshotId);
    await getStorageService().putFile({ companyId: f.companyId, namespace: "workspace-snapshots", originalFilename: null, objectKey,
      contentType: "application/octet-stream", body: Buffer.alloc(100) });
    // Its rows stand already, so that what is left to write locks nothing but the folder.
    await db.insert(workspaceOperations).values({ ...work!, id: operationId, heartbeatRunId: f.a, metadata: { ...work!.metadata, snapshotId } });
    await db.insert(executionWorkspaceSnapshots).values({ ...old!, id: snapshotId, sourceRunId: f.a, sourceOperationId: operationId,
      generation: old!.generation + 1, objectKey, status: "uploaded" });
    let commit!: () => void, wrote!: () => void;
    const written = new Promise<void>(resolve => { wrote = resolve; }), landed = new Promise<void>(resolve => { commit = resolve; });
    const late = db.transaction(async tx => {
      await tx.update(executionWorkspaceSnapshots).set({ status: "superseded" }).where(eq(executionWorkspaceSnapshots.id, old!.id));
      await tx.update(executionWorkspaceSnapshots).set({ status: "committed" }).where(eq(executionWorkspaceSnapshots.id, snapshotId));
      await tx.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}',
        to_jsonb(${snapshotId}::text))` }).where(eq(executionWorkspaces.id, f.workspaceId));
      wrote();
      await landed;
    });
    await written;
    const retry = f.retry();
    // The Retry has looked, and now waits for that row. Then the save lands.
    await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks
      where locktype = 'tuple' and relation = 'execution_workspaces'::regclass`))[0]!.n, { timeout: 30_000 }).toBeGreaterThan(0);
    commit();
    await late; await retry;
    await f.sweep();
    const runs = await f.successors(), waits = JSON.stringify((await f.wakes()).map(wake => wake.payload?.executionWait));
    expect(runs, waits).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.explicitUserContinuation, "in the task's own folder").not.toHaveProperty("readiness");
    expect((await folder()).metadata?.remoteWorkspace, "nobody holds the folder that this Retry goes on in").toMatchObject({ dirty: false, writerRunId: null, snapshotId });
    expect((await folder()).metadata?.remoteWorkspaceAbandonedEpochs).toEqual([expect.objectContaining({ runId: f.a, snapshotId })]);
  }, 60_000);

  it.each(["person", "provider_limit_reset"] as const)("counts only a person's Retry when deciding to leave a save: %s", async source => {
    const f = await seed({ task: true });
    const request = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorSource: "session", actorId: f.userId,
      idempotencyKey: randomUUID(), observedRunId: f.c, ...(source === "person" ? {} : { initiatedBy: source }) });
    expect(request.accepted).toBe(true);
    await f.heartbeat.resumeTaskRetry(f.companyId, request.requestId!);
    const [run] = await f.successors();
    expect(run?.contextSnapshot?.taskRetryRequestId).toBe(request.requestId);
    const wake = (await f.wakes()).find(w => w.id === request.requestId);
    expect(wake?.payload?.taskRetry).toMatchObject({ generationId: request.requestId, ...(source === "person" ? {} : { initiatedBy: source }) });
    // Same admitted start, two alternative failures: refusing the conversation, or failing to open the task's files.
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", finishedAt: new Date(),
      error: "Failed to acquire lease for environment fixture: native_harness_storage_hash_mismatch" }).where(eq(heartbeatRuns.id, run!.id));
    expect.soft(await retryMetRefusedConversation(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      sourceRunId: run!.id })).toBe(source === "person");
    // A Retry about a run that is not among this task's own: that refusal is another run's and says nothing about it.
    for (const sourceRunId of [randomUUID(), (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId),
      isNull(heartbeatRuns.issueId))).limit(1))[0]!.id]) expect.soft(await retryMetRefusedConversation(db, { companyId: f.companyId,
      agentId: f.agentId, issueId: f.issueId, sourceRunId }), "without the source run no refusal counts").toBe(false);
    await db.update(heartbeatRuns).set({ errorCode: "remote_workspace_restore_failed", error: "Store unavailable",
      resultJson: { remoteWorkspaceRestore: { snapshotId: f.source.snapshotId } } }).where(eq(heartbeatRuns.id, run!.id));
    const left = await saveNextRetryLeaves(db, { companyId: f.companyId, issueId: f.issueId,
      workspaceId: f.workspaceId, snapshotId: f.source.snapshotId });
    expect(left !== null).toBe(source === "person");
  }, 120_000);

  /** A start that could not put the task's saved files back into a sandbox: at the person's Retry, or at the server's own. */
  async function couldNotRestore(f: Awaited<ReturnType<typeof seed>>, observedRunId: string, initiatedBy?: "provider_limit_reset") {
    const request = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorSource: "session", actorId: f.userId,
      idempotencyKey: randomUUID(), observedRunId, ...(initiatedBy ? { initiatedBy } : {}) });
    expect(request.accepted).toBe(true);
    await f.heartbeat.resumeTaskRetry(f.companyId, request.requestId!);
    const [run] = await f.successors(), [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request.requestId!));
    expect(run?.contextSnapshot?.taskRetryRequestId, JSON.stringify(wake?.payload)).toBe(request.requestId);
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "remote_workspace_restore_failed", error: "Store unavailable", finishedAt: new Date(),
      runtimeMode: "legacy", resultJson: { remoteWorkspaceRestore: { snapshotId: f.source.snapshotId }, executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    }).where(eq(heartbeatRuns.id, run!.id));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.runId, run!.id), eq(agentWakeupRequests.status, "queued")));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    return run!;
  }

  const LEAVES = "Press Retry to try them once more; if that fails, the agent continues without them, in a new conversation";
  /** A card that asks the person, as the end of a start of the server's own left it. Its words do not name the save yet. Then the person's
   * Retry could not put the files back either: the next one goes on without them if it fails as well, and the end of that start says so. */
  async function cardWithOldWords() {
    const f = await seed({ task: true });
    // What the queue does at the end of a run that leaves its task without anybody at work.
    const end = async (run: typeof heartbeatRuns.$inferSelect) => {
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId)), [latestRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      await recoveryService(db, { enqueueWakeup: f.heartbeat.wakeup }).escalateStrandedAssignedIssue({ issue: issue!, previousStatus: "in_progress", latestRun: latestRun! });
    };
    const card = async () => {
      const open = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), inArray(issueRecoveryActions.status, ["active", "escalated"])));
      expect(open, "one card").toHaveLength(1);
      return open[0]!;
    };
    const notices = async () => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system"))))
      .filter(comment => comment.body.includes(LEAVES));
    const first = await couldNotRestore(f, f.c, "provider_limit_reset");
    await end(first);
    const old = await card();
    expect(old).toMatchObject({ status: "active", ownerType: "board", evidence: { latestRunId: first.id } });
    expect(old.nextAction).not.toContain(LEAVES);
    const second = await couldNotRestore(f, first.id);
    expect(await notices()).toEqual([]);
    return { f, old, second, card, notices, end };
  }

  it.each([["the same failure", "stranded_assigned_issue"], ["a run that was cut off", "native_session_interrupted"]])("new words on a card give back no try: it was about %s", async (_what, cause) => {
    const { f, old, second, card, notices, end } = await cardWithOldWords();
    // Its three tries are used up, as the writer of every card records it.
    const about = cause === old.cause ? { cause, fingerprint: old.fingerprint } : { cause, fingerprint: `native-session:${old.evidence.latestRunId}` };
    for (let n = 0; n < 2; n++) await issueRecoveryActionService(db).upsertSourceScoped({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "stranded_assigned_issue",
      ownerType: "board", ...about, evidence: old.evidence, nextAction: old.nextAction, maxAttempts: 3 });
    const spent = { status: "escalated", ownerType: "board", attemptCount: 3, maxAttempts: 3, wakePolicy: null, monitorPolicy: null };
    expect(await card()).toMatchObject({ ...spent, ...about, id: old.id });
    // Said once, also when the same end is seen twice.
    for (let n = 0; n < 2; n++) await end(second);
    const now = await card();
    expect.soft(now).toMatchObject({ ...spent, evidence: { latestRunId: second.id, recoveryBudget: { state: "exhausted", attemptsUsed: 3, maxAttempts: 3 } } });
    expect.soft(now.nextAction).toContain(LEAVES);
    expect(await notices()).toHaveLength(1);
  }, 60_000);

  it.each([["the same failure", "stranded_assigned_issue"], ["a run that was cut off", "native_session_interrupted"]])("a card that a person has stays hers with its new words: it was about %s", async (_what, cause) => {
    const { f, old, second, card, notices, end } = await cardWithOldWords();
    await db.update(issueRecoveryActions).set({ ownerType: "user", ownerUserId: f.userId, cause }).where(eq(issueRecoveryActions.id, old.id));
    await end(second);
    const now = await card();
    expect.soft(now).toMatchObject({ status: "active", ownerType: "user", ownerUserId: f.userId, evidence: { latestRunId: second.id } });
    expect.soft(now.nextAction).toContain(LEAVES);
    expect(await notices()).toHaveLength(1);
  }, 60_000);

  it.each([["the same failure", "stranded_assigned_issue"], ["a run that was cut off", "native_session_interrupted"]])("so does one whose tries are used up: it was about %s", async (_what, cause) => {
    const { f, old, second, card, end } = await cardWithOldWords();
    const recoveryBudget = { state: "exhausted", attemptsUsed: 3, maxAttempts: 3, cause, fingerprint: old.fingerprint };
    await db.update(issueRecoveryActions).set({ status: "escalated", ownerType: "user", ownerUserId: f.userId, cause, attemptCount: 3, maxAttempts: 3,
      evidence: { ...old.evidence, recoveryBudget } }).where(eq(issueRecoveryActions.id, old.id));
    await end(second);
    const now = await card();
    expect.soft(now).toMatchObject({ status: "escalated", ownerType: "user", ownerUserId: f.userId, attemptCount: 3, maxAttempts: 3,
      evidence: { latestRunId: second.id, recoveryBudget: { state: "exhausted", attemptsUsed: 3, maxAttempts: 3 } } });
    expect(now.nextAction).toContain(LEAVES);
  }, 60_000);

  it("leaves the words and the owner of a card alone that a person takes over while it is about to get new words", async () => {
    const { f, old, second, card, notices, end } = await cardWithOldWords(), mine = "I look into this myself.";
    let commit!: () => void, wrote!: () => void;
    const written = new Promise<void>(resolve => { wrote = resolve; }), landed = new Promise<void>(resolve => { commit = resolve; });
    const takeover = db.transaction(async tx => {
      await tx.update(issueRecoveryActions).set({ ownerType: "user", ownerUserId: f.userId, nextAction: mine }).where(eq(issueRecoveryActions.id, old.id));
      wrote();
      await landed;
    });
    await written;
    const ended = end(second);
    // That step has read the card as it was, and now waits for its row. Then the person has it.
    await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks
      where locktype = 'tuple' and relation = 'issue_recovery_actions'::regclass`))[0]!.n, { timeout: 30_000 }).toBeGreaterThan(0);
    commit();
    await takeover; await ended;
    expect(await card()).toMatchObject({ id: old.id, status: "active", ownerType: "user", ownerUserId: f.userId, nextAction: mine });
    expect(await notices()).toEqual([]);
  }, 60_000);

  const noSandboxTookIt = (f: Awaited<ReturnType<typeof seed>>, runId: string) => db.update(heartbeatRuns).set({ status: "failed", errorCode: "remote_workspace_restore_failed",
    error: "Store unavailable", finishedAt: new Date(), runtimeMode: "legacy",
    resultJson: { remoteWorkspaceRestore: { snapshotId: f.source.snapshotId }, executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, runId));
  // The person's first Retry could not open the task's files. Whether the next one may leave them is the person's choice, by pressing again. It tries them
  // once more, and when that fails, the server's next start of it goes on without them.
  it.each(["person", "provider_limit_reset", "restart_recovery", "person_comment"] as const)("leaves the save only at the person's own second press: %s", async source => {
    const f = await seed({ task: true });
    async function admitted(observedRunId: string, initiatedBy?: Exclude<typeof source, "person">) {
      const request = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorSource: "session", actorId: f.userId,
        idempotencyKey: randomUUID(), observedRunId, ...(initiatedBy ? { initiatedBy } : {}) });
      expect(request.accepted).toBe(true);
      await f.heartbeat.resumeTaskRetry(f.companyId, request.requestId!);
      const [run] = await f.successors(), [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request.requestId!));
      expect(run?.contextSnapshot?.taskRetryRequestId, JSON.stringify(wake?.payload)).toBe(request.requestId);
      return run!;
    }
    const first = await admitted(f.c);
    await noSandboxTookIt(f, first.id);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const next = await admitted(first.id, source === "person" ? undefined : source);
    expect(await readFreshWorkspaceReadiness(db as never, next), "it goes on in the task's own folder and tries the save again").toBeNull();
    await noSandboxTookIt(f, next.id);
    const folder = await readFreshWorkspaceReadiness(db as never, { ...next, id: randomUUID(), retryOfRunId: next.id });
    if (source === "person") expect(folder).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: next.id });
    else expect(folder, "and so does its next start").toBeNull();
  }, 120_000);

  // The same while that failed start still has a recovery that is not settled. Nothing above chooses the task's own folder then. The start
  // looks at the save once more when it prepares its folder, and there too only the person's own press leaves it.
  it.each(["person", "provider_limit_reset", "restart_recovery", "person_comment"] as const)("leaves it only then also while the failed start's recovery is open: %s", async source => {
    const f = await seed({ task: true });
    const [sandbox] = await db.insert(environments).values({ name: `Sandbox of ${f.issueId}`, driver: "sandbox" }).returning();
    await db.update(environmentLeases).set({ environmentId: sandbox!.id }).where(eq(environmentLeases.companyId, f.companyId));
    const first = await couldNotRestore(f, f.c);
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "stranded_assigned_issue", ownerType: "board",
      cause: "stranded_assigned_issue", fingerprint: `stranded:${first.id}`, nextAction: "Press Retry.",
      evidence: { latestRunId: first.id, runId: first.id, systemRecovery: createSystemRecovery(first.id) } });
    const request = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorSource: "session", actorId: f.userId,
      idempotencyKey: randomUUID(), observedRunId: first.id, ...(source === "person" ? {} : { initiatedBy: source }) });
    await f.heartbeat.resumeTaskRetry(f.companyId, request.requestId!);
    const [next] = await f.successors();
    expect(next?.contextSnapshot?.taskRetryRequestId, JSON.stringify((await f.wakes()).map(w => w.payload?.executionWait))).toBe(request.requestId);
    const before = await readFreshWorkspaceReadiness(db as never, next!);
    expect(before, "nothing chose the task's own folder yet").toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: first.id });
    const chosen = await verifyRetryWorkspace(db as never, undefined, next!, f.issueId, f.userId, before!);
    expect(chosen, "it goes on in the task's own folder and tries the save again").toMatchObject({ mode: "reuse_issue_workspace", workspaceId: f.workspaceId });
    await noSandboxTookIt(f, next!.id);
    const [after] = await db.insert(heartbeatRuns).values({ ...next!, id: randomUUID(), retryOfRunId: next!.id }).returning();
    const folder = await readFreshWorkspaceReadiness(db as never, after!);
    if (source !== "person") return void expect(folder, "and so does its next start").toBeNull();
    expect(folder).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: next!.id });
    expect(await verifyRetryWorkspace(db as never, undefined, after!, f.issueId, f.userId, folder!)).toMatchObject({ mode: "fresh_isolated_workspace", seenSave: { refusedAgain: true } });
  }, 120_000);

  it.each(["exhausted", "lost files", "Git rest", "owner stop"])(
    "an overtaken save preserves the existing way out: %s", async situation => {
      const f = await seed({ missing: true });
      // Retry is of the later failure, descended from the older failed save.
      await db.update(heartbeatRuns).set({ retryOfRunId: f.a }).where(eq(heartbeatRuns.id, f.c));
      await db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
        '{remoteWorkspace,state}', '"prepared"'::jsonb)` }).where(eq(heartbeatRuns.id, f.a));
      const failure = situation === "lost files" ? { code: "source_unavailable", retryClass: "use_alternative_strategy" }
        : situation === "Git rest" ? { code: "export_interrupted", retryClass: "user_action_required",
          cause: { label: "git_operation_in_progress", code: null, status: null } }
        : situation === "owner stop" ? { code: "copyback_stop_unconfirmed", retryClass: "recheck_evidence" }
        : { code: "export_interrupted", retryClass: "retry_transient" };
      await db.update(issueRecoveryActions).set({ evidence: { ...f.source.evidence,
        systemRecovery: { ...f.source.evidence.systemRecovery, state: "exhausted", phase: "preserve_files", attempts: 6,
          retriesUsed: 5, preservationOperationIds: [], failure: { ...failure, evidenceFingerprint: "e".repeat(64) } },
        workspaceRecovery: { ...f.source.evidence.workspaceRecovery, status: "blocked" },
        ...(situation === "owner stop" ? { workspaceOwnerRecovery: { state: "operator_required" } } : {})
      } }).where(eq(issueRecoveryActions.id, f.source.actionId));
      if (situation === "lost files") {
        // Probe with another connection at each actual store request, not with a timing threshold.
        const storage = getStorageService(), head = storage.headObject.bind(storage);
        const locked: boolean[] = [];
        const spy = vi.spyOn(storage, "headObject").mockImplementation(async (...args) => {
          const available = await db.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId))
            .for("update", { skipLocked: true });
          locked.push(!available.length);
          return head(...args);
        });
        try { await f.retry(); } finally { spy.mockRestore(); }
        expect(locked.length).toBeGreaterThan(0);
        expect(locked).not.toContain(true);
        const runs = await f.successors();
        expect(runs, JSON.stringify((await f.wakes()).map(w => w.payload?.executionWait))).toHaveLength(1);
        // The task's own saved folder holds nothing unsaved, so the Retry goes on there, and the person reads from where.
        expect(runs[0]!.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: f.c });
        expect(runs[0]!.contextSnapshot?.explicitUserContinuation).not.toHaveProperty("readiness");
        const said = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)))
          .filter(comment => comment.metadata?.kind === UNRECOVERED_FILES_NOTICE_KIND);
        expect(await said(), "not before that start has the folder").toEqual([]);
        // Two starts can come to that point. It is said once.
        for (let n = 0; n < 2; n++) await sayWhatFilesTheTurnHas(db as never, { companyId: f.companyId, issueId: f.issueId, runId: runs[0]!.id, workspaceId: f.workspaceId });
        const notices = await said();
        expect(notices.map(notice => notice.body)).toEqual(["Your agent is continuing from the last save. Files changed since then may be missing."]);
        expect(matchesUnrecoveredFilesNotice(notices[0]!.body, notices[0]!.presentation?.kind)).toBe(true);
        const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.source.actionId));
        expect(action?.nextAction).toBe("Continued from the last save. Files changed since then may be missing.");
      } else {
        await f.send("Keep the existing recovery option.");
        const [wake] = await f.wakes();
        expect(wake?.payload?.executionWait).toMatchObject(situation === "owner stop" ? { reason: "workspace_owner_stop_required" }
          : situation === "Git rest" ? { reason: "saved_work_user_action_required", message: expect.stringContaining("Git operation") }
          : { reason: "saved_work_recovery_failed", message: expect.stringContaining("Retry to try again") });
        expect(await f.successors()).toHaveLength(0);
      }
      expect((await f.coordinator()).failureCode).toBe(exhausted);
    });

  it("a refused earlier answer lets Retry record its own wait", async () => {
    const f = await seed({ missing: true });
    await f.answer();
    await f.retry();
    expect(await f.successors()).toHaveLength(0);
    const [answer, retry] = await f.wakes();
    expect(answer?.status).toBe("deferred_issue_execution");
    expect(retry).toMatchObject({ status: "deferred_issue_execution", reason: "task_retry", runId: null,
      payload: { executionWait: { reason: "workspace_repair_required", message: expect.stringContaining("not saved") } } });
  });

  it("keeps the input and tells the truth when the old files cannot be verified", async () => {
    const f = await seed({ missing: true });
    await f.send("Continue when safe");
    expect(await f.successors()).toHaveLength(0);
    const [wake] = await f.wakes();
    expect(wake?.status).toBe("deferred_issue_execution");
    expect(wake?.payload?.executionWait).toMatchObject({ reason: "workspace_repair_required", message: expect.stringContaining("not saved") });
    expect((await f.coordinator()).failureCode).toBe(exhausted);
  });

  it("keeps input until the earlier writer's recovery settles, even when the reference already says saved", async () => {
    const f = await seed({ pending: true });
    await f.send("Wait for the earlier writer");
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes())[0]?.payload?.executionWait).toMatchObject({ reason: "workspace_repair_required" });
    await f.recover();
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.companyId, f.companyId));
    await f.sweep();
    await expectOne(f);
  });

  it("waits for the newest result and re-enters its finalizer without a second turn", async () => {
    const f = await seed({ newest: true, pending: true });
    expect(await canResumePreservedResultFinalization(db, f.companyId, f.a, "pending")).toBe(true);
    await f.retry();
    expect(await f.successors(), JSON.stringify((await f.wakes()).map(w => [w.status, w.payload?.taskRetry, w.payload?.executionWait]))).toHaveLength(0);
    await f.recover();
    expect(await resumePreservedResultFinalization(db, f.companyId, f.a)).toBe(true);
    expect(await f.coordinator()).toMatchObject({ phase: "workspace_finalizing", resultId: f.resultId });
    expect(await f.successors()).toHaveLength(0);
  });

  it("applies a ready newest result once without running Retry as a second turn", async () => {
    const f = await seed({ newest: true });
    expect(await canResumePreservedResultFinalization(db, f.companyId, f.a)).toBe(true);
    await f.retry();
    await f.sweep();
    expect(await f.successors()).toHaveLength(0);
    expect(await f.coordinator()).toMatchObject({ phase: "workspace_finalizing", resultId: f.resultId });
    expect(await f.wakes()).toMatchObject([{ runId: f.a, status: "coalesced" }]);
  });

  it("carries two waiting messages in order, once on one turn", async () => {
    const f = await seed();
    const first = await f.comment("First question");
    const second = await f.send("Second question", true, [first]);
    await f.sweep(); await f.sweep();
    const run = await expectOne(f);
    expect(run.contextSnapshot?.wakeCommentIds).toEqual([first, second]);
  });

  it.each(["succeeded", "failed"])("starts the second chat receipt exactly once at first-run release: %s", async status => {
    const f = await seed();
    const first = await f.send("First receipt", true);
    const second = await f.send("Second receipt", true);
    await f.sweep(); await f.sweep();
    const run = await expectOne(f);
    expect(run.contextSnapshot?.wakeCommentIds).toEqual([first]);
    const remaining = (await f.wakes()).filter(w => w.status === "deferred_issue_execution");
    expect(remaining).toMatchObject([{ payload: { commentId: second } }]);
    const releaseFirst = await complete(f, run.id, status);
    expect((await releaseFirst()).outcome.kind).toBe("promoted");
    await releaseFirst();
    expect(await f.successors()).toMatchObject([{ wakeupRequestId: remaining[0]!.id, responsibleUserId: f.userId,
      contextSnapshot: { wakeCommentIds: [second] } }]);
  });

  async function complete(f: Awaited<ReturnType<typeof seed>>, runId: string, status: string) {
    // Exercise the production completion drain, not the periodic recovery pass.
    const prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        getRoutineEnv: input => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
        resolveResponsibleUserId: input => prep.resolveResponsibleUserIdForRunSeed({
          ...input, issueContext: input.issue, source: input.source as WakeupOptions["source"],
          triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"],
          routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        }),
        resolveSessionBeforeForWakeup: async input => {
          const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
          return state.resolveSessionBeforeForWakeup(agent!, input.taskKey);
        },
      }),
      recovery: {
        escalateStrandedAssignedIssue: async () => { throw new Error("the second message is waiting"); },
        escalateStrandedRecoveryIssueInPlace: async () => { throw new Error("the second message is waiting"); },
      },
    });
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: f.issueId, nativePhase: "committed",
      startedAt: new Date(), finishedAt: new Date(), status }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId, phase: "committed" });
    await db.update(issues).set({ status: "in_progress", executionRunId: runId }).where(eq(issues.id, f.issueId));
    return () => release({ companyId: f.companyId, runId, now: new Date(), suppressImmediateRecovery: true });
  }

  it.each(["success", "setup failure"])("takes the earlier answer before the person's two Retry presses: %s", async outcome => {
    const f = await seed({ missing: true, busy: true, shared: true });
    // Ordinary questions from before the interrupted turn are historical.
    const earlier = await f.comment("The original request after the older questions");
    await db.update(issueComments).set({ createdAt: new Date(Date.now() - 59.5 * 60_000) }).where(eq(issueComments.id, earlier));
    const answer = await f.answer();
    await f.retry(); await f.retry();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes()).map(w => w.status)).toEqual(["deferred_issue_execution", "deferred_issue_execution", "coalesced"]);
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    // The old writer used the same wait label on both receipts before the save was verified.
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000),
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,reason}', '"finalizing_saved_result"'::jsonb)`
    }).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await f.sweep();
    const next = await expectOne(f);
    expect(next.contextSnapshot).toMatchObject({ interactionId: answer, interactionStatus: "answered" });
    if (outcome === "setup failure") {
      await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: f.issueId,
        executionStage: "preparing", errorCode: "setup_failed", startedAt: new Date(), finishedAt: new Date(),
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, next.id));
      await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: next.id,
        phase: "terminal_failure", failureCode: "setup_failed" });
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
      const again = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.userId,
        actorSource: "session", idempotencyKey: randomUUID(), observedRunId: next.id });
      expect(again.accepted).toBe(true);
      expect((await f.wakes()).find(w => w.id === again.requestId)?.payload?.taskRetry).toMatchObject({ sourceRunId: next.id });
      return;
    }
    const release = await complete(f, next.id, "succeeded");
    await release(); await f.sweep();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes()).filter(w => w.status === "deferred_issue_execution")).toHaveLength(0);
  });

  it("does not fold another person's earlier answer into Retry", async () => {
    const f = await seed({ task: true, missing: true });
    const other = randomUUID();
    await db.insert(authUsers).values({ id: other, name: "Another member", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other, membershipRole: "member", status: "active" });
    const answer = await f.answer(other);
    await f.retry();
    expect(await f.successors()).toHaveLength(0);
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    await f.sweep();
    const next = await expectOne(f);
    expect(next.contextSnapshot?.wakeReason).toBe("task_retry");
    expect(next.contextSnapshot?.interactionId).not.toBe(answer);
    expect((await f.wakes()).find(w => w.payload?.interactionId === answer)).toMatchObject({
      requestedByActorId: other, runId: null, status: "deferred_issue_execution" });
  });

  it.each(["answer", "Retry"])("releases a parked %s after its missing receipt arrives", async kind => {
    const f = await seed({ missing: true });
    if (kind === "answer") await f.answer(); else await f.retry();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes())[0]?.status).toBe("deferred_issue_execution");
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.companyId, f.companyId));
    await f.sweep();
    const next = await expectOne(f);
    if (kind === "answer") {
      expect.soft(next.contextSnapshot?.savedPersonDecision).toMatchObject({ kind: "answer", wakeId: next.wakeupRequestId });
      expect(await db.transaction(tx => savedRunCurrent(tx as unknown as typeof db, next, "claim"))).toBe(true);
      const checked = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId,
        runId: next.id, expectedStatus: "queued", now: new Date() });
      expect(checked, checked.outcome === "cancelled" ? checked.reason : "answer promotion").toMatchObject({ outcome: "not_stale" });
    }
  });

  it.each(["terminal failure", "committed", "seven open cards", "legacy", "legacy with seven open cards"])("heals an old parked message on the first pass: %s", async kind => {
    const f = await seed({ committed: kind === "committed", busy: kind.includes("seven"), legacyLast: kind.startsWith("legacy") });
    const id = await f.send("Already saved", true);
    await f.sweep();
    const run = await expectOne(f);
    expect(run.contextSnapshot?.wakeCommentIds).toEqual([id]);
  });

  it("does not strand admission racing the old save's settlement", async () => {
    const f = await seed({ missing: true });
    // The save holds the coordinator until its preservation receipt is committed.
    // Admission must back off instead of waiting for this transaction's lock.
    await db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.a)).for("update");
      await tx.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
      await f.send("A question during recovery");
      expect(await f.successors()).toHaveLength(0);
      expect((await f.wakes())[0]?.payload?.executionWait).toMatchObject({ reason: "controller_settling" });
    });
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.companyId, f.companyId));
    await f.sweep();
    await expectOne(f);
  }, 30_000);

  it.each([false, true])("does not pass an unreconciled later writer (already waiting: %s)", async parked => {
    const f = await seed({ unreconciled: true });
    await f.send("Do not run yet", parked);
    await f.sweep();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes())[0]?.status).toBe("deferred_issue_execution");
  });

  it("requires a verified Stop even with a committed snapshot", async () => {
    const f = await seed();
    await db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.heartbeatRunId, f.a));
    await f.send("Do not overlap");
    await f.sweep();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.coordinator()).failureCode).toBe(exhausted);
  });

  it.each(["wrong archive", "live writer", "wrong final receipt", "wrong generation", "unrelated workspace"])(
    "does not retire a saved result with contradictory evidence: %s", async fault => {
      const f = await seed();
      if (fault === "live writer") await db.update(executionWorkspaces).set({ metadata:
        sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,writerRunId}', to_jsonb(${f.c}::text))`,
      }).where(eq(executionWorkspaces.id, f.workspaceId));
      else if (fault === "unrelated workspace") await db.update(executionWorkspaces).set({ sourceIssueId: null }).where(eq(executionWorkspaces.id, f.workspaceId));
      else if (fault === "wrong final receipt") await db.update(workspaceOperations).set({ status: "failed" }).where(and(
        eq(workspaceOperations.heartbeatRunId, f.a), eq(workspaceOperations.phase, "workspace_finalize")));
      else await db.update(workspaceOperations).set({ metadata: sql`${workspaceOperations.metadata} || ${JSON.stringify(
        fault === "wrong generation" ? { generation: 199 } : { sha256: "f".repeat(64) })}::jsonb` }).where(eq(workspaceOperations.id, f.source.operationId));
      await f.send("Do not pass a bad receipt");
      expect(await f.successors()).toHaveLength(0);
      expect((await f.coordinator()).failureCode).toBe(exhausted);
    });

  it("does not treat an old snapshot as the later writer's save without its own release proof", async () => {
    const f = await seed({ noBaseline: true });
    await f.send("Still waiting");
    await f.sweep();
    expect(await f.successors()).toHaveLength(0);
  });

  it.each(["backlog", "blocked", "reassigned"])("a board change after the answer lift keeps its receipt: %s", async change => {
    const f = await seed({ missing: true, task: change === "reassigned" });
    await f.answer();
    const [waiting] = await f.wakes();
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.id, waiting!.id));
    await f.sweep();
    const next = await expectOne(f);
    const task = and(eq(issues.companyId, f.companyId), eq(issues.id, f.issueId));
    expect((await db.select().from(issues).where(task))[0]?.status).toBe("todo");
    await db.update(issues).set(change === "reassigned" ? { assigneeAgentId: null, assigneeUserId: f.userId }
      : { status: change, blockedTransitionAt: change === "blocked" ? new Date() : null }).where(task);
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId,
      runId: next.id, expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled" });
    expect(await f.successors()).toHaveLength(0);
    expect((await f.wakes())[0]).toMatchObject({ id: waiting!.id, status: "deferred_issue_execution", runId: null });
  });

  it("one saved answer delivered directly and by the sweep at once still gets one run", async () => {
    const f = await seed({ missing: true });
    const card = await f.answer();
    const [waiting] = await f.wakes();
    expect(waiting).toMatchObject({ status: "deferred_issue_execution", idempotencyKey: `question-response:${card}` });
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.id, waiting!.id));
    // The first worker committed its wake but did not record the reply.
    // A new worker reclaims the delivery while the sweep promotes the wake.
    const delivery = and(eq(issueQuestionResponseDeliveries.companyId, f.companyId), eq(issueQuestionResponseDeliveries.interactionId, card));
    const [pending] = await db.update(issueQuestionResponseDeliveries).set({ status: "delivering", deliveryMode: null,
      lastAttemptAt: new Date(Date.now() - 60 * 60_000) }).where(delivery).returning();
    await Promise.all([f.sweep(), questionResponseDeliveryService(db, { heartbeat: f.heartbeat }).deliver(card)]);
    const [retried] = await db.select().from(issueQuestionResponseDeliveries).where(delivery);
    expect(retried?.attemptCount).toBe(pending!.attemptCount + 1);
    const next = await expectOne(f);
    expect(next).toMatchObject({ wakeupRequestId: waiting!.id, contextSnapshot: { interactionId: card } });
    await f.sweep();
    expect(await f.wakes()).toHaveLength(1);
    expect((await expectOne(f)).id).toBe(next.id);
  });

  it.each(["unchanged", "status version", "board decision", "Stop", "already parked todo"])(
    "a promoted saved answer still belongs to the original decision: %s", async change => {
      const f = await seed({ missing: true, task: true });
      const card = await f.answer();
      const [waiting] = await f.wakes();
      expect(waiting?.status).toBe("deferred_issue_execution");
      const task = and(eq(issues.companyId, f.companyId), eq(issues.id, f.issueId));
      await db.update(issues).set({ status: change === "already parked todo" ? "todo" : "in_progress",
        startedAt: new Date(), blockedTransitionAt: null }).where(task);
      await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(eq(agentWakeupRequests.id, waiting!.id));
      await f.sweep();
      if (change === "already parked todo") {
        expect(await f.successors()).toHaveLength(0);
        expect((await f.wakes())[0]).toMatchObject({ id: waiting!.id, status: "deferred_issue_execution", runId: null });
        expect((await f.coordinator()).failureCode).toBe(exhausted);
        return;
      }
      const next = await expectOne(f);
      expect(next).toMatchObject({ wakeupRequestId: waiting!.id, contextSnapshot: { interactionId: card } });
      if (change === "board decision") await db.update(issues).set({ lastStatusDecisionId: randomUUID() }).where(task);
      if (change === "status version") await db.update(issues).set({ statusVersion: sql`${issues.statusVersion} + 1` }).where(task);
      if (change === "Stop") {
        const now = new Date();
        await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
          contextSnapshot: { issueId: f.issueId }, status: "cancelled", finishedAt: now,
          resultJson: { personStop: { requestedAt: now.toISOString() } } });
      }
      // The queued receipt has no execution owner until claim. Also check
      // the later guards with that exact owner, so a missing claim cannot
      // mask a changed decision. Leave the real queued row for dispatch.
      await db.transaction(async tx => {
        const current = (stage: "claim" | "checkout" | "dispatch") => savedRunCurrent(tx as unknown as typeof db, next, stage);
        expect.soft(await current("claim"), "claim").toBe(change === "unchanged");
        await tx.update(issues).set({ executionRunId: next.id }).where(task);
        expect.soft(await current("checkout"), "checkout").toBe(change === "unchanged");
        expect.soft(await current("dispatch"), "dispatch").toBe(change === "unchanged");
        await tx.update(issues).set({ executionRunId: null }).where(task);
      });
      const checked = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId,
        runId: next.id, expectedStatus: "queued", now: new Date() });
      if (change === "unchanged") expect(checked.outcome).toBe("not_stale");
      else {
        expect(checked.outcome).toBe("cancelled");
        expect((await f.wakes())[0]).toMatchObject({ id: waiting!.id, status: "deferred_issue_execution", runId: null });
      }
    });

  it("does not deliver a waiting answer over a subsequent Stop", async () => {
    const f = await seed({ missing: true });
    await f.answer();
    const [waiting] = await f.wakes();
    expect(waiting?.status).toBe("deferred_issue_execution");
    const now = new Date();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      contextSnapshot: { issueId: f.issueId }, status: "cancelled", finishedAt: now,
      resultJson: { personStop: { requestedAt: now.toISOString() } } });
    await db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, f.source.operationId));
    await f.sweep();
    expect(await f.successors()).toHaveLength(0);
    expect((await f.coordinator()).failureCode).toBe(exhausted);
  });

  it.each(["private chat", "already posted", "shared", "withheld", "deleted", "different person", "withdrawn"])(
    "links to an earlier answer without storing another copy: %s", async kind => {
      const f = await seed({ shared: kind === "shared" });
      if (kind === "already posted" || kind === "deleted") await db.insert(issueComments).values({ companyId: f.companyId,
        issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: f.a,
        body: f.terminal.result.summary, deletedAt: kind === "deleted" ? new Date() : null });
      if (kind === "withdrawn") await db.update(heartbeatRuns).set({
        resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('contentDeletedAt', now())`,
      }).where(eq(heartbeatRuns.id, f.a));
      if (kind === "withheld") await db.update(heartbeatRuns).set({
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"skipIssueComment":true}'::jsonb`,
      }).where(eq(heartbeatRuns.id, f.a));
      if (kind === "different person") {
        const other = randomUUID();
        await db.insert(authUsers).values({ id: other, name: "Another reader", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
        await db.update(heartbeatRuns).set({ responsibleUserId: other }).where(eq(heartbeatRuns.id, f.a));
      }
      await f.send("What size gate?");
      await f.sweep();
      const next = await expectOne(f);
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId),
        eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
      const hidden = ["already posted", "withheld", "deleted", "withdrawn"].includes(kind);
      expect(notices).toHaveLength(hidden ? 0 : 1);
      if (!hidden) {
        expect(notices[0]?.body).toContain("earlier");
        // Never duplicate an answer in metadata, even in a private chat.
        const details = notices[0]?.metadata?.sections.flatMap(section => section.rows);
        expect(details).toContainEqual(expect.objectContaining({ type: "run_link", runId: f.a }));
        expect(JSON.stringify(notices[0])).not.toContain(f.terminal.result.summary);
        expect(notices[0]).toMatchObject({ noSync: true, chatDeliveryIntent: null });
      }
      const turn = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        context: next.contextSnapshot!, runId: next.id, summary: null, exposeLowTrustRaw: false });
      const note = turn.messages.find(m => m.id === notices[0]?.id);
      if (!hidden) expect(note?.body).toContain("earlier");
      expect(note?.body ?? "").not.toContain(f.terminal.result.summary);
    });

  it.each(["person Stop", "newer run", "accepted success"])("does not continue a cancelled recovery ahead of %s", async kind => {
    const f = await seed({ newest: kind !== "newer run", task: true, cancelledResult: kind !== "accepted success" });
    if (kind === "person Stop") await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "execution_finalization_deadline_exceeded",
      resultJson: { personStop: { requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, f.a));
    await ensureFreshContinuation(db, { companyId: f.companyId, runId: f.a, trigger: "held_recovery",
      recoveredCancellationActionId: f.source.actionId });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.source.actionId));
    expect(hold!.evidence.freshContinuation).toBeUndefined();
  });
});
