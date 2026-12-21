import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { and, eq, ne } from "drizzle-orm";
import { expect, it } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  activityLog, agents, approvals, authUsers, companies, companyMemberships, completionContracts, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { NativeProviderProcessCrashedError } from "../vendor/paperclip-runner/index.js";
import { attentionService } from "../services/attention.js";
import { executionControlSchedule } from "../services/execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { expediteFreshContinuationChecks } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { executePaperclipNativeSession, nativeProviderRecoveryEvidence } from "../services/native-runtime/native-session-executor.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "../services/native-runtime/native-terminal-hold.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { inspectOnlineLegacyWorkspaceRecoveryHold } from "../services/online-legacy-workspace-recovery.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("interrupted native sessions with ambiguous state", () => {
  const h = createAttentionServiceHarness();

  async function fail(mode: "workspace" | "interrupted" | "crashed", priorBootstraps = 0) {
    const db = h.db;
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: "HLD", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "opencode", model: "test-model" } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Prepare the notes", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId }).returning();
    const issueId = issue!.id;
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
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
    if (mode === "workspace") {
      const [environment] = await db.insert(environments).values({ name: "Prepared workspace", driver: "sandbox" }).returning();
      await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
        provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
        metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    }
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution, ...(mode === "workspace" ? {
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: runId, leaseId, providerLeaseId,
        remoteCwd: "/work", resourceDisposition: "destroy" },
    } : {}) } }).where(eq(heartbeatRuns.id, runId));
    const cause = mode === "crashed" ? "native_provider_process_crashed" : "native_session_interrupted";
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const hold = async () => (await holds()).find(row => row.cause === cause)!;
    const coordinator = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    // Inject only the provider boundary error. The executor classifies it and writes both holds itself.
    async function attempt(failure: Error, leaseOwner?: string) {
      const abort = async () => { throw failure; };
      await expect(executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, leaseOwner,
        backend: { descriptor: abort, openSession: abort } })).rejects.toThrow(failure.message);
    }
    let leaseOwner: string | undefined, firstHoldId: string | undefined;
    for (let n = 1; n <= priorBootstraps; n++) {
      await attempt(new Error("provider_initialize_timeout"), leaseOwner);
      const [retry] = await coordinator();
      expect(retry).toMatchObject({ phase: "retryable_failure", attempt: n, failureCode: cause,
        failureDetail: { recoveryMode: "bootstrap_retry" } });
      const pending = await hold();
      firstHoldId ??= pending.id;
      expect(pending).toMatchObject({ id: firstHoldId, status: "active", ownerType: "agent", attemptCount: n });
      const claims = await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: native.runnerInstanceId,
        now: retry!.nextAttemptAt!, onError: error => { throw error; } });
      expect(claims).toMatchObject([{ runId, attempt: n }]);
      leaseOwner = claims[0]!.leaseOwner;
    }
    await attempt(mode === "crashed" ? new NativeProviderProcessCrashedError("provider was killed by SIGKILL", null)
      : new Error("runner_remote_process_identity_unavailable"), leaseOwner);
    const [final] = await coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", attempt: priorBootstraps + 1, nextAttemptAt: null, failureCode: cause,
      failureDetail: { recoveryMode: "ambiguous_state" } });
    const cards = async () => (await attentionService(db).list(companyId, { userId, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === issueId);
    const transfers = () => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")));
    const owner = mode === "crashed" ? "board" : "system";
    expect.soft(final!.failureDetail?.recoveryOwner).toEqual({ kind: owner });
    expect.soft(await hold()).toMatchObject({ ...(firstHoldId ? { id: firstHoldId, status: "escalated", attemptCount: 3 } : { status: "active" }),
      ownerType: owner, returnOwnerAgentId: agentId,
      evidence: { runId, recoveryMode: "ambiguous_state" } });
    const blocked = await db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.updated")));
    expect.soft(blocked).toMatchObject([{ details: { status: "blocked", reason: cause, unblockOwner: owner } }]);
    expect.soft((await cards()).map(item => item.subject.id)).toEqual(owner === "board" ? [(await hold()).id] : []);
    return { companyId, issueId, runId, agentId, userId, leaseId, hold, holds, cards, transfers };
  }


  type WarmIngressOptions = {
    providerWork?: boolean;
    lifecycle?: "warm" | "per_turn";
    leasePolicy?: "reuse_by_environment" | "ephemeral";
    maintenance?: "compaction" | "goal_control" | null;
    chat?: boolean;
  };

  async function warmIngress(options: WarmIngressOptions = {}) {
    const { providerWork = false, lifecycle = "per_turn",
      leasePolicy = lifecycle === "warm" ? "reuse_by_environment" : "ephemeral", maintenance = null, chat = false } = options;
    const db = h.db;
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: "HLD", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "opencode", model: "test-model" } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Prepare the notes", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" } : {}) }).returning();
    const issueId = issue!.id;
    const compactionRequestId = randomUUID(), goalControlRequestId = randomUUID();
    const maintenanceContext = maintenance === "compaction"
      ? { contextCompactionRequestId: compactionRequestId }
      : maintenance === "goal_control"
        ? { goalControlRequestId, runnerGoalControl: { requestId: goalControlRequestId, action: "pause" } }
        : {};
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", startedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, ...maintenanceContext,
        ...(chat ? { conversationSessionGeneration: issue!.conversationSessionGeneration } : {}) } }).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const leaseId = randomUUID();
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: leaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Prepare the notes.", workMode: "standard" },
      workspace: { cwd: tmpdir(), repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: lifecycle === "warm"
          ? { mode: "warm", idleTimeoutMs: 300_000 }
          : { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    const [environment] = await db.insert(environments).values({ name: `Warm sandbox ${companyId}`, driver: "sandbox" }).returning();
    const providerLeaseId = randomUUID();
    await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy,
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/workspace",
        ...(leasePolicy === "reuse_by_environment" ? { runnerTaskLifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } } : {}) } });
    const now = Date.now();
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      createdAt: new Date(now - 60_000), finishedAt: new Date(now - 5_000),
      contextSnapshot: { issueId }, runnerProfileJson: { sessionCheckpoint: { providerSessionId: "inherited-thread" } } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: {
      nativeExecutionInput: execution,
      nativePreparationFencingVersion: 1,
      sessionCheckpoint: {
        driverKind: "codex_app_server", backendKind: "runner", sessionId: "inherited-thread", cursor: null,
        identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
        providerSessionId: "inherited-thread", activeTurnId: null, terminal: null, terminalTurns: [], semanticResult: null,
        pendingRuntimeRequests: [], lineage: [],
      },
    } }).where(eq(heartbeatRuns.id, runId));
    if (providerWork) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1,
      stream: "system", level: "info", eventType: "turn.started" });
    const failure = new Error("runner_ingress_auth_failed: Runner ingress did not complete PRP authentication before the deadline.");
    const abort = async () => { throw failure; };
    const target = { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", environmentId: environment!.id,
      leaseId, providerKey: "daytona",
      ...(lifecycle === "warm" ? { reusableLeaseConfigured: true,
        runnerLifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } } : {}) } as never;
    const maintenanceInput = maintenance === "compaction"
      ? { sessionCompaction: { requestId: compactionRequestId } }
      : maintenance === "goal_control"
        ? { sessionGoalControl: { requestId: goalControlRequestId, action: "pause" as const } }
        : {};
    await expect(executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
      runnerExecutionTarget: target, backend: { descriptor: abort, openSession: abort }, ...maintenanceInput })).rejects.toThrow(failure.message);
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const hold = async () => (await holds()).find(row => row.cause === "runner_ingress_startup_failed")!;
    const coordinator = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const cards = async () => (await attentionService(db).list(companyId, { userId, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === issueId);
    return { companyId, issueId, runId, agentId, userId, holds, hold, coordinator, cards, normalizedSessionId: native.normalizedSessionId };
  }

  it("keeps a genuinely warm run's ingress startup failure with an inherited checkpoint with the system and delivers the saved continuation once", async () => {
    const db = h.db;
    const f = await warmIngress({ providerWork: false, lifecycle: "warm", leasePolicy: "reuse_by_environment" });
    const [final] = await f.coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", failureCode: "runner_ingress_startup_failed",
      failureDetail: { recoveryMode: "ambiguous_state", recoveryOwner: { kind: "system" }, inheritedCheckpointOnly: true } });
    expect.soft(await f.hold()).toMatchObject({ ownerType: "system", status: "active",
      evidence: { runId: f.runId, recoveryMode: "ambiguous_state", inheritedCheckpointOnly: true } });
    expect.soft(await f.cards()).toHaveLength(0);
    const blocked = await db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.updated")));
    expect.soft(blocked).toMatchObject([{ details: { status: "blocked", reason: "runner_ingress_startup_failed", unblockOwner: "system" } }]);
    await settleUnrecoverableExecutions(db);
    expect(await f.cards()).toHaveLength(0);
    expect(await f.hold()).toMatchObject({ status: "resolved", ownerType: "system",
      evidence: { freshContinuation: { sourceRunId: f.runId } } });
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued notes')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(runs).toHaveLength(1);
    expect(runs).toMatchObject([{ status: "succeeded", contextSnapshot: { issueId: f.issueId,
      wakeReason: "issue_recovery_action_restored", previousRunId: f.runId, retryOfRunId: f.runId },
      stdoutExcerpt: expect.stringContaining("continued notes") }]);
    expect(await f.cards()).toHaveLength(0);
  }, 60_000);

  it("continues a chat task's warm ingress startup failure in the same conversation", async () => {
    const db = h.db;
    const f = await warmIngress({ providerWork: false, lifecycle: "warm", leasePolicy: "reuse_by_environment", chat: true });
    const [final] = await f.coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", failureCode: "runner_ingress_startup_failed",
      failureDetail: { recoveryMode: "ambiguous_state", recoveryOwner: { kind: "system" }, inheritedCheckpointOnly: true } });
    await settleUnrecoverableExecutions(db);
    expect(await f.cards()).toHaveLength(0);
    expect(await f.hold()).toMatchObject({ status: "resolved", ownerType: "system",
      evidence: { freshContinuation: { sourceRunId: f.runId, session: "kept" } } });
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued chat')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(runs).toHaveLength(1);
    expect(runs).toMatchObject([{ status: "succeeded", contextSnapshot: { issueId: f.issueId,
      wakeReason: "issue_recovery_action_restored", previousRunId: f.runId, retryOfRunId: f.runId },
      stdoutExcerpt: expect.stringContaining("continued chat") }]);
    expect(runs[0]!.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(await f.cards()).toHaveLength(0);
  }, 60_000);

  it("shows a chat that waits for its person with a named reason instead of a silent system hold", async () => {
    const db = h.db;
    const f = await warmIngress({ providerWork: false, lifecycle: "warm", leasePolicy: "reuse_by_environment", chat: true });
    await db.update(issues).set({ status: "in_review", conversationState: "waiting" }).where(eq(issues.id, f.issueId));
    await settleUnrecoverableExecutions(db);
    const held = await f.hold();
    expect(held).toMatchObject({ status: "active", ownerType: "board",
      evidence: { freshContinuationCheck: { kind: "person_owned", reason: "in_review" } } });
    expect(held.nextAction).toBe("This chat is waiting for its person's review or next message.");
    expect(held.resolutionNote).toBe("in_review");
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", conversationState: "waiting" });
    // No fresh session was started while the chat waits for its person.
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId))).toEqual([]);
  }, 60_000);

  it("records warm ingress recovery evidence without reading the whole context snapshot twice", async () => {
    const f = await warmIngress({ providerWork: false, lifecycle: "warm", leasePolicy: "reuse_by_environment" });
    const masked = { body: "masked message body", secret: "SECRET-MASKED" };
    const humanResponses = [{ id: "answer", answer: "SECRET-ANSWER" }];
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId,
      wakeComment: masked, executionContinuation: { humanResponses } } }).where(eq(heartbeatRuns.id, f.runId));
    const statements: string[] = [];
    const wrapBuilder = (builder: object): object => new Proxy(builder, {
      get(b, key) {
        if (key === "then") return (onFulfilled?: unknown, onRejected?: unknown) => {
          try { statements.push((b as { toSQL(): { sql: string } }).toSQL().sql); } catch { /* non-builder */ }
          return (b as PromiseLike<unknown>).then(onFulfilled as never, onRejected as never);
        };
        const value = Reflect.get(b, key, b);
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => {
          const result = Reflect.apply(value, b, args);
          return result && typeof result === "object" ? wrapBuilder(result as object) : result;
        };
      },
    });
    const capturing = new Proxy(h.db, {
      get(target, prop, receiver) {
        if (prop !== "select") return Reflect.get(target, prop, receiver);
        return (fields?: Record<string, unknown>) =>
          wrapBuilder((target.select as (fields?: Record<string, unknown>) => object)(fields));
      },
    }) as typeof h.db;
    const evidence = await nativeProviderRecoveryEvidence({ db: capturing, runId: f.runId,
      sourceFailureCode: "runner_ingress_startup_failed", opensTaskWork: true, executionTargetKind: "remote" });
    expect(evidence).toMatchObject({ recoveryMode: "ambiguous_state", inheritedCheckpointOnly: true });
    expect(statements.length).toBeGreaterThan(0);
    expect(statements.filter(sql => sql.includes("context_snapshot"))).toEqual([]);
    expect(statements.filter(sql => /SECRET-MASKED|SECRET-ANSWER|masked message/.test(sql))).toEqual([]);
    const fallbackStart = statements.length;
    const fallback = await nativeProviderRecoveryEvidence({ db: capturing, runId: f.runId,
      sourceFailureCode: "runner_ingress_startup_failed", executionTargetKind: "remote" });
    expect(fallback).toMatchObject({ recoveryMode: "ambiguous_state", inheritedCheckpointOnly: true });
    const fallbackStatements = statements.slice(fallbackStart);
    expect(fallbackStatements.filter(sql => /SECRET-MASKED|SECRET-ANSWER|masked message/.test(sql))).toEqual([]);
    const contextStatements = fallbackStatements.filter(sql => sql.includes("context_snapshot"));
    expect(contextStatements).toHaveLength(1);
    const contextSql = contextStatements[0]!;
    const maintenanceRefs = [...contextSql.matchAll(/context_snapshot"?\s*->>\s*'([^']+)'/g)].map(match => match[1]);
    expect(new Set(maintenanceRefs)).toEqual(new Set(["contextCompactionRequestId", "goalControlRequestId", "resumeSessionGoalHeartbeat"]));
    expect(contextSql.match(/context_snapshot/g)!.length).toBe(maintenanceRefs.length);
  });

  it("keeps a warm ingress startup failure with recorded provider work with the board", async () => {
    const f = await warmIngress({ providerWork: true, lifecycle: "warm", leasePolicy: "reuse_by_environment" });
    const [final] = await f.coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", failureCode: "runner_ingress_startup_failed",
      failureDetail: { recoveryMode: "ambiguous_state", recoveryOwner: { kind: "board" } } });
    const held = await f.hold();
    expect(held).toMatchObject({ ownerType: "board", status: "active",
      evidence: { runId: f.runId, recoveryMode: "ambiguous_state" } });
    expect((await f.cards()).map(item => item.subject.id)).toEqual([held.id]);
  }, 60_000);

  it.each(["compaction", "goal_control"] as const)("keeps a maintenance-only run (%s) hitting the warm ingress failure board-owned", async maintenance => {
    const f = await warmIngress({ providerWork: false, lifecycle: "warm", leasePolicy: "reuse_by_environment", maintenance });
    const [final] = await f.coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", failureCode: "runner_ingress_startup_failed",
      failureDetail: { recoveryMode: "ambiguous_state", recoveryOwner: { kind: "board" } } });
    expect(final!.failureDetail).not.toHaveProperty("inheritedCheckpointOnly");
    const held = await f.hold();
    expect(held).toMatchObject({ ownerType: "board", status: "active",
      evidence: { runId: f.runId, recoveryMode: "ambiguous_state" } });
    expect(held.evidence).not.toHaveProperty("inheritedCheckpointOnly");
    expect((await f.cards()).map(item => item.subject.id)).toEqual([held.id]);
  }, 60_000);

  it("keeps a per_turn run with an ephemeral lease hitting the warm ingress failure unchanged", async () => {
    const f = await warmIngress({ providerWork: false, lifecycle: "per_turn", leasePolicy: "ephemeral" });
    const [final] = await f.coordinator();
    expect(final).toMatchObject({ phase: "terminal_failure", failureCode: "runner_ingress_startup_failed",
      failureDetail: { recoveryMode: "ambiguous_state", recoveryOwner: { kind: "board" } } });
    expect(final!.failureDetail).not.toHaveProperty("inheritedCheckpointOnly");
    const held = await f.hold();
    expect(held).toMatchObject({ ownerType: "board", status: "active",
      evidence: { runId: f.runId, recoveryMode: "ambiguous_state" } });
    expect((await f.cards()).map(item => item.subject.id)).toEqual([held.id]);
  }, 60_000);

  it("keeps the Company view quiet while saved work recovers and continues once", async () => {
    const db = h.db;
    const f = await fail("workspace");
    const save = (await f.holds()).find(row => row.cause === "native_continuation_requires_reconciliation")!;
    expect(save).toMatchObject({ ownerType: "system", status: "resolved", outcome: "blocked" });
    const recovery = readSystemRecovery(save.evidence)!;
    expect(recovery.state).toBe("scheduled");
    const workspace = { id: f.runId, companyId: f.companyId, sourceIssueId: f.issueId };
    const held = await f.hold();
    for (const ownerType of ["board", "system"]) {
      const match = await inspectOnlineLegacyWorkspaceRecoveryHold(db, { workspace, recovery: { ...held, ownerType } });
      expect.soft(match?.preparedSource?.runId, ownerType).toBe(f.runId);
    }
    expect(await inspectOnlineLegacyWorkspaceRecoveryHold(db, { workspace, recovery: { ...held, ownerType: "system",
      evidence: { ...held.evidence, recoveryMode: "exact_checkpoint_resume" } } })).toBeNull();
    await settleUnrecoverableExecutions(db);
    expect.soft(await f.cards()).toHaveLength(0);
    expect((await f.hold()).evidence.freshContinuationCheck).toMatchObject({ kind: "exact_recovery_pending" });
    // Supply the saved-work completion receipt, without running a remote sandbox.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, f.leaseId));
    expect(await updateSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: save.id },
      recovery, { ...recovery, state: "complete", phase: "reconcile_effects", nextAttemptAt: null, revision: recovery.revision + 1 })).toBe(true);
    await db.transaction(tx => expediteFreshContinuationChecks(tx as unknown as typeof db, f));
    await settleUnrecoverableExecutions(db);
    expect(await f.cards()).toHaveLength(0);
    expect(await f.hold()).toMatchObject({ status: "resolved", ownerType: "system" });
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('continued notes')"], cwd: process.cwd() } }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(runs).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeReason: "issue_recovery_action_restored",
      forceFreshSession: true }, stdoutExcerpt: expect.stringContaining("continued notes") }]);
    expect(await f.cards()).toHaveLength(0);
    expect(await f.transfers()).toHaveLength(0);
  }, 60_000);

  it.each([0, 2])("hands a refused interruption to the board once after %i bootstrap failures", async prior => {
    const f = await fail("interrupted", prior);
    const [approval] = await h.db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval", status: "pending", payload: {} }).returning();
    await h.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    const published: unknown[] = [];
    const off = subscribeCompanyLiveEvents(f.companyId, event => {
      if (event.type === "activity.logged" && event.payload.entityId === f.issueId &&
          event.payload.action === "issue.execution_recovery_handed_off") published.push(event.payload);
    });
    try {
      await settleUnrecoverableExecutions(h.db);
      await settleUnrecoverableExecutions(h.db);
    } finally { off(); }
    expect.soft(published).toHaveLength(1);
    const held = await f.hold();
    expect.soft(held).toMatchObject({ ownerType: "board", evidence: { freshContinuationCheck: { kind: "person_owned" } } });
    expect.soft(await f.transfers()).toMatchObject([{ details: { recoveryActionId: held.id, reason: "recovery_refused" } }]);
    expect((await f.cards()).map(card => card.subject.id)).toEqual([held.id]);
  });

  it("does not hand a reassigned interruption to the board at refusal or at the deadline", async () => {
    const f = await fail("interrupted");
    const held = await f.hold();
    await h.db.update(issues).set({ assigneeAgentId: null, assigneeUserId: f.userId }).where(eq(issues.id, f.issueId));
    await settleUnrecoverableExecutions(h.db);
    expect.soft(await f.cards()).toHaveLength(0);
    await settleUnrecoverableExecutions(h.db, new Date(held.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS));
    expect.soft(await f.hold()).toMatchObject({ id: held.id, ownerType: "system", status: "resolved", outcome: "cancelled" });
    expect(await f.transfers()).toHaveLength(0);
  });

  it.each([0, 2])("hands off an unsettled interruption exactly once at the deadline after %i bootstrap failures", async prior => {
    const f = await fail("interrupted", prior);
    await h.db.insert(activityLog).values(Array.from({ length: 6 }, () => ({ companyId: f.companyId, actorType: "system",
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: f.issueId,
      details: { outcome: "queued" }, createdAt: new Date(Date.now() - 5 * 60_000) })));
    await settleUnrecoverableExecutions(h.db);
    const pending = await f.hold();
    expect(pending.evidence.freshContinuationCheck).toMatchObject({ kind: "backoff" });
    const due = pending.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS;
    expect.soft(await executionControlSchedule(h.db).disposition()).toBe(due);
    await settleUnrecoverableExecutions(h.db, new Date(due - 1));
    expect.soft(await f.cards()).toHaveLength(0);
    await settleUnrecoverableExecutions(h.db, new Date(due));
    await settleUnrecoverableExecutions(h.db, new Date(due + 1));
    expect.soft(await f.hold()).toMatchObject({ id: pending.id, ownerType: "board", updatedAt: new Date(due) });
    expect.soft(await f.transfers()).toMatchObject([{ details: { recoveryActionId: pending.id, reason: "recovery_time_bound" } }]);
    expect((await f.cards()).map(card => card.subject.id)).toEqual([pending.id]);
  });

  it("keeps an ambiguous provider crash with the board", async () => {
    const f = await fail("crashed");
    await settleUnrecoverableExecutions(h.db);
    expect(await f.cards()).toHaveLength(1);
    expect(await h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId), ne(heartbeatRuns.id, f.runId)))).toEqual([]);
  });
});
