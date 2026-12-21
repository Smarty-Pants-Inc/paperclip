// Fork suite. A terminal hold written in the same failure transaction as the
// system's own save of that run stays the system's while the save and the
// fresh continuation can act: no stall wake, no Inbox card for the task the
// system continues by itself. Real Postgres; the failure transaction is the
// native executor's, with a prepared workspace.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, completionContracts, environmentLeases, environments,
  heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { NativeProviderTerminalFailure } from "../vendor/paperclip-runner/index.js";
import { attentionService } from "../services/attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { expediteFreshContinuationChecks } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";
import { failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../services/system-recovery-state.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a terminal hold written beside the system's save of its run", () => {
  const h = createAttentionServiceHarness();

  type Mode = "native_provider_terminal_failed" | "native_session_retry_exhausted" | "ambiguous" | "native_checkpoint_resume_refused";

  /** The native executor ends the run itself, with a prepared workspace the same transaction saves. */
  async function failWithSave(mode: Mode, priorBootstraps = 0) {
    const db = h.db;
    const companyId = randomUUID(), agentId = randomUUID(), leadId = randomUUID(), userId = randomUUID(), runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `R${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} },
      { id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
        adapterConfig: { provider: "opencode", model: "test-model" } },
    ]);
    const [parent] = await db.insert(issues).values({ companyId, title: "Wait for the notes", status: "todo",
      assigneeAgentId: leadId, createdByUserId: userId, responsibleUserId: userId }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Prepare the notes", status: "in_progress", workMode: "standard",
      parentId: parent!.id, assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId }).returning();
    const issueId = issue!.id;
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", startedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId, ...(mode === "native_checkpoint_resume_refused" ? { requireSameSession: true } : {}) } }).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const leaseId = randomUUID(), providerLeaseId = randomUUID();
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: leaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Prepare the notes.", workMode: "standard" },
      workspace: { cwd: tmpdir(), repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    const [environment] = await db.insert(environments).values({ name: `Prepared workspace ${runId}`, driver: "sandbox" }).returning();
    await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution,
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: runId, leaseId, providerLeaseId,
        remoteCwd: "/work", resourceDisposition: "destroy" } } }).where(eq(heartbeatRuns.id, runId));
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const saveHold = async () => (await holds()).find(row => row.fingerprint === `native-workspace:${runId}`)!;
    const terminalHold = async (cause?: string) => (await holds()).filter(row => row.evidence.runId === runId
      && row.fingerprint !== `native-workspace:${runId}` && (!cause || row.cause === cause))
      .sort((a, b) => Number(b.status === "active" || b.status === "escalated") - Number(a.status === "active" || a.status === "escalated")
        || b.createdAt.getTime() - a.createdAt.getTime() || (a.id < b.id ? 1 : -1))[0]!;
    const coordinator = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    async function attempt(failure: Error, leaseOwner?: string) {
      const abort = async () => { throw failure; };
      await expect(executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, leaseOwner,
        backend: { descriptor: abort, openSession: abort } })).rejects.toThrow();
    }
    let leaseOwner: string | undefined;
    const transient = () => new Error("provider_initialize_timeout");
    for (let n = 1; n <= priorBootstraps; n++) {
      await attempt(transient(), leaseOwner);
      const retry = await coordinator();
      expect(retry).toMatchObject({ phase: "retryable_failure", attempt: n });
      const claims = await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: native.runnerInstanceId,
        now: retry.nextAttemptAt!, onError: error => { throw error; } });
      leaseOwner = claims[0]!.leaseOwner;
    }
    const final = mode === "native_provider_terminal_failed"
      ? new NativeProviderTerminalFailure("provider_failed", false)
      : mode === "ambiguous" ? new Error("runner_remote_process_identity_unavailable") : transient();
    await attempt(final, leaseOwner);
    const finalCoordinator = await coordinator();
    expect(finalCoordinator).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
    if (mode === "native_provider_terminal_failed") {
      // The safe-replacement pass already refused this run for fresh continuation, so the disposition pass owns it.
      await db.update(nativeRunFinalizations).set({
        failureDetail: { ...(finalCoordinator.failureDetail ?? {}), replacementDenied: "provider_failure_meaning_unverified" },
      }).where(eq(nativeRunFinalizations.runId, runId));
    }
    const expectedCause = mode === "ambiguous" ? "native_session_interrupted"
      : mode === "native_session_retry_exhausted" ? mode
      : mode;
    expect(finalCoordinator.failureCode, "the failure is classified by the executor").toBe(mode === "ambiguous" ? "native_session_interrupted" : mode);
    const terminal = await terminalHold(expectedCause);
    expect(terminal, "the failure transaction writes the terminal hold").toMatchObject({ kind: "active_run_watchdog", cause: expectedCause });
    const save = await saveHold();
    expect(save, "the same transaction records the system's own save").toMatchObject({ status: "resolved", outcome: "blocked",
      ownerType: "system", cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}` });
    expect(readSystemRecovery(save.evidence)).toMatchObject({ sourceRunId: runId, state: "scheduled" });

    async function cards() {
      const found: Array<{ view: string; key: string; kind: string }> = [];
      for (const view of ["mine", "company"] as const) {
        const res = await attentionService(db).list(companyId, { userId, view });
        for (const item of res.items) {
          const subjectId = item.subject?.id ?? null;
          const relatedId = item.relatedIssue?.id ?? null;
          if (subjectId !== issueId && relatedId !== issueId) continue;
          found.push({ view, kind: item.sourceKind, key: `${item.sourceKind}:${subjectId ?? relatedId}` });
        }
      }
      return found;
    }
    async function stallSweepWakes() {
      const heartbeat = heartbeatService(db);
      try {
        const result = await wakeWaitersOfStalledIssues(db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
        return { result, wakes: await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, leadId),
          eq(agentWakeupRequests.reason, "issue_blocker_stalled"))) };
      } finally { await heartbeat.drainActiveRunExecutions(); }
    }
    const completeSave = async (state: "complete" | "exhausted" = "complete") => {
      const save = await saveHold();
      const previous = readSystemRecovery(save.evidence)!;
      const next = state === "complete"
        ? { ...previous, state: "complete" as const, phase: "reconcile_effects" as const, nextAttemptAt: null, revision: previous.revision + 1 }
        : failSystemRecovery(previous, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
      expect(await updateSystemRecovery(db, { companyId, issueId, runId, actionId: save.id }, previous, next)).toBe(true);
      return next;
    };
    return { companyId, issueId, runId, agentId, userId, leaseId, parentId: parent!.id, holds, saveHold, terminalHold, coordinator,
      cards, stallSweepWakes, completeSave };
  }

  it.each(["native_provider_terminal_failed", "native_session_retry_exhausted"] as const)(
    "%s: the system keeps the hold quiet while it saves and continues the task", async mode => {
    const f = await failWithSave(mode, mode === "native_session_retry_exhausted" ? 2 : 0);

    // While the save is still pending, nothing reaches a waiter or a person.
    const pendingCards = await f.cards();
    const pendingWakes = await f.stallSweepWakes();
    expect({
      cards: [...new Set(pendingCards.map(card => `${card.view}:${card.key}`))],
      wakes: pendingWakes.wakes.length,
    }, "no card and no waiter wake while the save is pending").toEqual({ cards: [], wakes: 0 });
    expect(await f.terminalHold(mode)).toMatchObject({ ownerType: "system", status: "active" });

    // The save completes; the same system pass continues the task in a fresh run.
    await f.completeSave("complete");
    await h.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, f.leaseId));
    await h.db.transaction(tx => expediteFreshContinuationChecks(tx as unknown as typeof h.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId }));
    await settleUnrecoverableExecutions(h.db);
    expect(await f.cards()).toEqual([]);
    expect(await f.terminalHold(mode)).toMatchObject({ status: "resolved", ownerType: "system", outcome: "restored" });
    const continuations = (await f.holds()).filter(row => (row.evidence.freshContinuation as { sourceRunId?: string } | undefined)?.sourceRunId === f.runId);
    expect(continuations).toMatchObject([{ status: "resolved", ownerType: "system", outcome: "restored",
      evidence: { freshContinuation: { sourceRunId: f.runId, trigger: "recovery_refused" }, continuationDelivery: "pending" } }]);

    // The recorded continuation still starts the same fresh run.
    await h.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued notes')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(h.db);
    await deliverReconciledExecutions(h.db, heartbeat.wakeup);
    await deliverReconciledExecutions(h.db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const continued = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(continued).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeReason: "issue_recovery_action_restored", forceFreshSession: true } }]);
    expect(await f.cards()).toEqual([]);
    expect((await f.stallSweepWakes()).wakes).toEqual([]);
  }, 120_000);

  it("keeps the ambiguous-interruption shape as it is: zero cards and zero wakes", async () => {
    const f = await failWithSave("ambiguous");
    expect(await f.terminalHold("native_session_interrupted")).toMatchObject({ ownerType: "system", status: "active" });
    expect(await f.cards()).toEqual([]);
    expect((await f.stallSweepWakes()).wakes).toEqual([]);
  }, 120_000);

  it("keeps a person-owned checkpoint refusal the board's, even beside the same save", async () => {
    const f = await failWithSave("native_checkpoint_resume_refused");
    expect(await f.terminalHold()).toMatchObject({ ownerType: "board", status: "active",
      cause: "native_checkpoint_resume_refused" });
    expect(await f.cards()).not.toEqual([]);
    expect((await f.stallSweepWakes()).wakes.length).toBeGreaterThan(0);
  }, 120_000);

  it("a save that fails hands to the board once, with one card", async () => {
    const f = await failWithSave("native_provider_terminal_failed");
    await f.completeSave("exhausted");
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    const first = await f.stallSweepWakes();
    expect(first.wakes).toHaveLength(1);
    // The same pass again wakes nobody new.
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
    await settleUnrecoverableExecutions(h.db);
    expect(new Set((await f.cards()).map(card => card.key)).size).toBe(1);
  }, 120_000);

  it("a refused continuation hands the hold to the board once, with one card", async () => {
    const f = await failWithSave("native_provider_terminal_failed");
    await f.completeSave("complete");
    const [approval] = await h.db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval",
      status: "pending", payload: {} }).returning();
    await h.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    await settleUnrecoverableExecutions(h.db);
    await settleUnrecoverableExecutions(h.db);
    expect(await f.terminalHold()).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
  }, 120_000);
});
