// Fork suite. A terminal hold written in the same failure transaction as the
// system's own save of that run stays the system's while the save and the
// fresh continuation can act: no stall wake, no Inbox card for the task the
// system continues by itself. Real Postgres, real runnerd, PRP and the fake
// Codex app server behind a fault proxy; no backend method is replaced.
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, completionContracts, createDb,
  environmentLeases, environments, heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { attentionService } from "../services/attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { expediteFreshContinuationChecks } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";
import { failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../services/system-recovery-state.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";

describeEmbeddedPostgres("a terminal hold written beside the system's save of its run", () => {
  const fixture = nativeRestartFixture();

  type Mode = "native_provider_terminal_failed" | "native_session_retry_exhausted" | "ambiguous" | "native_checkpoint_resume_refused";

  /** The native executor ends the run itself, with a prepared workspace the same transaction saves. */
  async function failWithSave(mode: Mode, priorBootstraps = 0) {
    const { temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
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
    const root = join(runtimeRoot, `saved-work-${runId}`);
    const work = join(root, "work");
    await mkdir(work, { recursive: true });
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: leaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.insert(environments).values({ name: `Prepared workspace ${runId}`, driver: "sandbox" });
    const [environment] = await db.select().from(environments).where(eq(environments.name, `Prepared workspace ${runId}`));
    await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Prepare the notes.", workMode: "standard" },
      workspace: { cwd: work, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution,
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: runId, leaseId, providerLeaseId,
        remoteCwd: "/work", resourceDisposition: "destroy" } } }).where(eq(heartbeatRuns.id, runId));

    // The provider is the real fake Codex app server. The startup modes make the provider
    // refuse its bootstrap; the turn modes give a real completion report the server rejects.
    const resultFile = join(root, "result.json");
    await mkdir(root, { recursive: true });
    const { revision, criteria } = execution.completionContract.contract;
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Completed the task.", completionClaim: {
        contractRevision: revision, objectiveSatisfied: mode !== "native_provider_terminal_failed" && mode !== "ambiguous",
        criteria: criteria.map(c => ({ criterionId: c.id, status: mode === "native_provider_terminal_failed" || mode === "ambiguous" ? "unknown" : "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));

    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const saveHold = async () => (await holds()).find(row => row.fingerprint === `native-workspace:${runId}`)!;
    const terminalHold = async (cause?: string) => (await holds()).filter(row => row.evidence.runId === runId
      && row.fingerprint !== `native-workspace:${runId}` && (!cause || row.cause === cause))
      .sort((a, b) => Number(b.status === "active" || b.status === "escalated") - Number(a.status === "active" || a.status === "escalated")
        || b.createdAt.getTime() - a.createdAt.getTime() || (a.id < b.id ? 1 : -1))[0]!;
    const coordinator = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    let attemptNumber = 0;
    async function attempt(leaseOwner?: string) {
      attemptNumber += 1;
      const normalizedSessionId = execution.session.normalizedSessionId!;
      const directory = join(root, normalizedSessionId, `attempt-${attemptNumber}`);
      const home = join(directory, "home");
      await mkdir(home, { recursive: true });
      const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
      try {
        const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
          completionFeedback: result => nativeCompletionFeedback(db, runId, result),
          codexTransportFactory: () => {
            const bundle = createRunnerdCodexTransport({
              runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
              codexArgs: ["--state-file", join(directory, "provider-state.json"), "--terminal-result-file", resultFile,
                "--durable-turn-ids", ...(mode === "native_session_retry_exhausted" || mode === "native_checkpoint_resume_refused"
                  ? ["--reject-thread-start", "unclassified_provider_initialize_failure"] : [])],
              stateDirectory: directory, environment: { CODEX_HOME: home, PATH: process.env.PATH }, sourceCodexHome: home,
              lifecyclePolicy: execution.session.lifecyclePolicy,
              prpIdentity: { runnerInstanceId: native.runnerInstanceId!, environmentLeaseId: leaseId,
                normalizedSessionId, runId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
              controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
            });
            transports.push(bundle);
            return bundle.transport;
          } });
        await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, leaseOwner,
          backend }).catch(() => undefined);
      } finally {
        for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      }
    }
    let leaseOwner: string | undefined;
    for (let n = 1; n <= priorBootstraps; n++) {
      await attempt(leaseOwner);
      const retry = await coordinator();
      expect(retry).toMatchObject({ phase: "retryable_failure", attempt: n });
      const claims = await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: native.runnerInstanceId,
        now: retry.nextAttemptAt!, onError: error => { throw error; } });
      leaseOwner = claims[0]!.leaseOwner;
    }
    await attempt(leaseOwner);
    const finalCoordinator = await coordinator();
    expect(finalCoordinator).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
    expect(finalCoordinator.resultId, "no result is committed").toBeNull();
    // The provider ends its turn with an error, and nobody knows how far it came. An interruption of that kind (its own
    // cause, native_session_interrupted) is not reached here; native-ambiguous-system-hold covers it.
    if (mode === "ambiguous") expect(finalCoordinator.failureDetail).toMatchObject({ recoveryMode: "ambiguous_state",
      originalFailureCode: "provider_terminal_error_missing" });
    if (mode === "native_provider_terminal_failed") {
      // The safe-replacement pass already refused this run for fresh continuation, so the disposition pass owns it.
      await db.update(nativeRunFinalizations).set({
        failureDetail: { ...(finalCoordinator.failureDetail ?? {}), replacementDenied: "provider_failure_meaning_unverified" },
      }).where(eq(nativeRunFinalizations.runId, runId));
    }
    const expectedCause = mode === "native_provider_terminal_failed" || mode === "ambiguous"
      ? "native_provider_terminal_failed" : mode;
    expect(finalCoordinator.failureCode, "the failure is classified by the executor").toBe(expectedCause);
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
    return { db, companyId, issueId, runId, agentId, userId, leaseId, parentId: parent!.id, holds, saveHold, terminalHold, coordinator,
      cards, stallSweepWakes, completeSave };
  }

  realProcessIt.each(["native_provider_terminal_failed", "native_session_retry_exhausted"] as const)(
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
    await f.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, f.leaseId));
    await f.db.transaction(tx => expediteFreshContinuationChecks(tx as unknown as typeof f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId }));
    await settleUnrecoverableExecutions(f.db);
    expect(await f.cards()).toEqual([]);
    expect(await f.terminalHold(mode)).toMatchObject({ status: "resolved", ownerType: "system", outcome: "restored" });
    const continuations = (await f.holds()).filter(row => (row.evidence.freshContinuation as { sourceRunId?: string } | undefined)?.sourceRunId === f.runId);
    expect(continuations).toMatchObject([{ status: "resolved", ownerType: "system", outcome: "restored",
      evidence: { freshContinuation: { sourceRunId: f.runId, trigger: "recovery_refused" }, continuationDelivery: "pending" } }]);

    // The recorded continuation still starts the same fresh run.
    await f.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued notes')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(f.db);
    await deliverReconciledExecutions(f.db, heartbeat.wakeup);
    await deliverReconciledExecutions(f.db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const continued = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(continued).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeReason: "issue_recovery_action_restored", forceFreshSession: true } }]);
    expect(await f.cards()).toEqual([]);
    expect((await f.stallSweepWakes()).wakes).toEqual([]);
  }, 180_000);

  realProcessIt("keeps the hold of a turn the provider ended with an error system-owned while the save acts: zero cards and zero wakes", async () => {
    const f = await failWithSave("ambiguous");
    expect(await f.terminalHold("native_provider_terminal_failed")).toMatchObject({ ownerType: "system", status: "active",
      evidence: { recoveryMode: "ambiguous_state" } });
    expect(await f.cards()).toEqual([]);
    expect((await f.stallSweepWakes()).wakes).toEqual([]);
  }, 120_000);

  realProcessIt("keeps a person-owned checkpoint refusal the board's, even beside the same save", async () => {
    const f = await failWithSave("native_checkpoint_resume_refused");
    expect(await f.terminalHold()).toMatchObject({ ownerType: "board", status: "active",
      cause: "native_checkpoint_resume_refused" });
    expect(await f.cards()).not.toEqual([]);
    expect((await f.stallSweepWakes()).wakes.length).toBeGreaterThan(0);
  }, 120_000);

  realProcessIt("a save that fails hands to the board once, with one card", async () => {
    const f = await failWithSave("native_provider_terminal_failed");
    await f.completeSave("exhausted");
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    const first = await f.stallSweepWakes();
    expect(first.wakes).toHaveLength(1);
    // The same pass again wakes nobody new.
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
    await settleUnrecoverableExecutions(f.db);
    expect(new Set((await f.cards()).map(card => card.key)).size).toBe(1);
  }, 120_000);

  realProcessIt("a refused continuation hands the hold to the board once, with one card", async () => {
    const f = await failWithSave("native_provider_terminal_failed");
    await f.completeSave("complete");
    const [approval] = await f.db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval",
      status: "pending", payload: {} }).returning();
    await f.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    await settleUnrecoverableExecutions(f.db);
    await settleUnrecoverableExecutions(f.db);
    expect(await f.terminalHold()).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    const cards = await f.cards();
    expect(new Set(cards.map(card => card.key)).size).toBe(1);
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
    expect((await f.stallSweepWakes()).wakes).toHaveLength(1);
  }, 120_000);
});
