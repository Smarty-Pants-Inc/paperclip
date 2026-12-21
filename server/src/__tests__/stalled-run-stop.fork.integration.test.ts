import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases,
  heartbeatRunEvents, issueRecoveryActions,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { environmentService, toEnvironmentLease } from "../services/environments.js";
import { issueService } from "../services/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("stalled native run Stop retries", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = "local-board";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stalled-run-stop-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Person", email: "person@stall.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    // Observe every committed change, including any disappearance between the decision and a retry.
    await db.execute(sql`create table stop_changes (seq serial, run_id uuid, decision jsonb)`);
    await db.execute(sql`create function record_stop_change() returns trigger as $$ begin
      insert into stop_changes(run_id, decision) values(new.id, new.result_json->'stalledRunStop');
      return new; end $$ language plpgsql`);
    await db.execute(sql`create trigger record_stop_change after update on heartbeat_runs for each row
      when (old.result_json->'stalledRunStop' is distinct from new.result_json->'stalledRunStop')
      execute function record_stop_change()`);
  }, 120_000);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  type Run = typeof heartbeatRuns.$inferSelect;
  const read = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]!);
  const actions = (issueId: string) => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));

  // Stop at the committed native launch, before a provider is started. Exercise the same preparation,
  // fingerprint, checkpoint search and rebind on the first run and on each actual queued successor.
  async function admit(id: string, issueId: string) {
    const [row] = await db.update(heartbeatRuns).set({ status: "running", issueId, scopeKind: "issue",
      startedAt: sql`coalesce(${heartbeatRuns.startedAt}, now())` }).where(eq(heartbeatRuns.id, id)).returning();
    const run = row!, { companyId, agentId } = run;
    const [agent] = await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId)).returning();
    const [issue] = await db.update(issues).set({ executionRunId: id, status: "in_progress" }).where(eq(issues.id, issueId)).returning();
    const taskSession = (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId)))[0] ?? null;
    const state = createHeartbeatRunState(db);
    const issueContext = await createHeartbeatRunPreparation(db).getIssueExecutionContext(companyId, issueId);
    const context = { ...run.contextSnapshot, conversationMode: Boolean(issue!.conversationAgentId), paperclipTaskMarkdown: "Continue" };
    const runtimeConfig = agent!.adapterConfig;
    const config = { runtimeConfig, agentIdentity: undefined, issueAssigneeOverrides: null, managedAiRuntime: undefined,
      runtimeSkillEntries: [] };
    const environment = await environmentService(db).ensureLocalEnvironment();
    const prepared = await prepareHeartbeatSession(db, {
      run, agent: agent!, task: { context, issueRef: issue!, issueContext, taskProjectContext: null, workspaceProjectContext: null,
        wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { ...config, originalAiIssueOverrides: null, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [],
        routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment }, getLatestAgentConfigRevision: state.getLatestAgentConfigRevision,
    });
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: id, environmentId: environment.id }).returning();
    const events: unknown[] = [];
    const selected = await selectHeartbeatRuntime(db, {
      run, agent: agent!, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true,
        runtimeConfig, adapterConfig: runtimeConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext, context, executionContinuation: null, safeWakeComments: [],
        safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: prepared.taskResumeSessionId,
        isFailedChatRunRetry: false, getFreshSessionHandoff: prepared.getFreshSessionHandoff, authorizeSavedContext: prepared.authorizeSavedContext,
        configFreshness: { session: { reset: prepared.resetTaskSession, resetReasons: prepared.sessionResetReasons,
          taskSessionAvailable: !!taskSession, credentialIdentityResetRunId: prepared.credentialIdentityResetRunId } } },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: process.cwd(), repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
      config: { ...config, runScopedMentionedSkillKeys: [], instructionCopy: null, resolvedConfig: runtimeConfig },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async event => { events.push(event); }, onNativeLifecycleSelected: event => events.push(event),
      onProviderResourceDisposition: event => events.push(event), onNativeOwnershipHeld: () => events.push("held"),
      stopControllerLease: () => events.push("selected"),
    });
    expect(events).toContain("selected");
    if (!selected.selected || !selected.nativeExecution) throw new Error("No native execution");
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(eq(environmentLeases.id, lease!.id));
    const sessionId = selected.nativeExecution.session.normalizedSessionId;
    if (!sessionId) throw new Error("No native session selected");
    const persisted = await read(id);
    const identity = { runId: id, companyId, issueId, agentId, sessionId };
    const sourceInstanceId = persisted.runnerInstanceId!;
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: persisted.completionContractId!,
      completionContractSha256: persisted.completionContractSha256!, sourceInstanceId, controlPlaneSourceInstanceId: "stall-control" });
    await port.openRun({ identity, sourceInstanceId, backendKind: "runner" });
    const checkpoint = await port.loadSessionCheckpoint();
    expect(persisted.nativeSessionId).toBe(sessionId);
    // A provider save, not admission alone, advances the pointer. Rebinding clears the cursor.
    async function saveCheckpoint(providerSessionId: string, cursor: string) {
      await port.checkpointSession({ backendKind: "runner", driverKind: persisted.driverKind, sessionId: providerSessionId,
        providerSessionId, cursor, identity, semanticResult: null, terminal: null, activeTurnId: "turn-1", terminalTurns: [],
        pendingRuntimeRequests: [] });
    }
    async function publish(providerSessionId: string, cursor: string) {
      await saveCheckpoint(providerSessionId, cursor);
      const published = await state.upsertTaskSession({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, prepared.configuredModel, prepared.sessionConfigMetadata),
        sessionDisplayId: providerSessionId, lastRunId: id, lastError: null });
      expect(published?.lastRunId).toBe(id);
    }
    const started = () => port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${sourceInstanceId}:1`,
      sourceInstanceId, sourceSeq: 1, sourceKind: "runner", runId: id, normalizedSessionId: sessionId,
      eventType: "session.started", priority: 0, emittedAt: new Date().toISOString(), payload: {} });
    return { sessionId, checkpoint, saveCheckpoint, publish, started, resumeId: prepared.taskResumeSessionId };
  }

  // The tool has not returned. The provider acknowledged the steer but never read the message.
  async function stalledTurn(provider?: "pi_rpc" | "codex", waiting = true, checkpointOnly = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const opening = randomUUID(), commentId = randomUUID(), wakeId = randomUUID();
    const progress = new Date(Date.now() - 31 * 60_000), ack = new Date(progress.getTime() + 60_000);
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: companyId.slice(0, 8), defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running",
      adapterType: "paperclip_runner", adapterConfig: provider === "pi_rpc" ? { provider, model: "paperclip/gpt-6.1-sol" } : { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      createdByUserId: userId, ...(provider !== "pi_rpc" ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" } : {}) });
    const generation = provider === "codex" ? { conversationSessionGeneration: 0 } : {};
    const author = { companyId, issueId, ...generation, authorType: "user" as const, authorUserId: userId };
    const requestedAt = new Date(ack.getTime() - 1000);
    await db.insert(issueComments).values([
      { ...author, id: opening, body: "Opening", createdAt: new Date(progress.getTime() - 1000) },
      ...(waiting ? [{ ...author, id: commentId, body: "Follow-up", createdAt: requestedAt }] : []),
    ]);
    if (waiting) await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wakeId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt, finishedAt: ack,
      idempotencyKey: `conversation-comment:${commentId}`, payload: { issueId, commentId, _paperclipWakeContext: {
        issueId, taskId: issueId, ...generation, source: "issue.comment", wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
      } } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", ...(provider ? {} : { runtimeMode: "native", nativeIssueId: issueId }),
      invocationSource: "on_demand", createdAt: progress, startedAt: progress, responsibleUserId: userId, nextEventSeq: 3,
      contextSnapshot: { issueId, taskId: issueId, ...generation, wakeCommentId: opening, wakeCommentIds: [opening] },
      resultJson: !waiting ? {} : { queuedSteeringAcknowledgements: { [commentId]: { status: "acknowledged", queueId: wakeId,
        turnId: "turn-1", acknowledgedAt: ack.toISOString(), afterEventSeq: 2 } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const saved = provider ? await admit(runId, issueId) : null;
    const providerSessionId = randomUUID();
    if (saved && checkpointOnly) {
      await saved.saveCheckpoint(providerSessionId, "42");
      // The run has its own checkpoint, but the task has only the empty session row.
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId });
    } else await saved?.publish(providerSessionId, "42");
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 1, eventType: "item.started", sourceEventId: "tool", createdAt: progress,
        payload: { prpEvent: { turnId: "turn-1", itemId: "call-1", payload: { kind: "builtinToolCall" } } } },
      ...(waiting ? [{ companyId, runId, agentId, seq: 2, eventType: "item.completed", sourceEventId: "ack", createdAt: ack,
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:steer:${commentId}`, payload: { kind: "steering_acknowledgement" } } } }] : []),
    ]);
    const addCoordinator = () => db.insert(nativeRunFinalizations).values({ companyId, runId, issueId, phase: "observed" });
    return { companyId, agentId, issueId, runId, opening, commentId, wakeId, progress, addCoordinator, saved, providerSessionId };
  }

  // Restart the registered worker to rediscover an overdue run without sleeping through its retry interval.
  async function scan() {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await heartbeatService(db).registerActiveRunSilenceWork(coordinator, () => true).ready;
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  }

  async function deliver(companyId: string, issueId: string, runId: string, wakeId?: string) {
    const heartbeat = heartbeatService(db);
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    if (wakeId) await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wakeId });
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    return runs.filter(row => row.contextSnapshot?.issueId === issueId && row.contextSnapshot.previousRunId === runId);
  }

  async function start(provider: "pi_rpc" | "codex", waiting = true, mismatch?: "pointer" | "checkpoint" | "unpublished") {
    const f = await stalledTurn(provider, waiting, mismatch === "unpublished");
    const { runId, issueId, companyId, agentId, commentId, wakeId } = f;
    if (mismatch === "checkpoint") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,identity,runId}', to_jsonb(${randomUUID()}::text))`,
    }).where(eq(heartbeatRuns.id, runId));
    if (mismatch === "pointer") await db.update(agentTaskSessions).set({
      sessionParamsJson: sql`jsonb_set(${agentTaskSessions.sessionParamsJson}, '{sessionId}', to_jsonb(${randomUUID()}::text))` })
      .where(eq(agentTaskSessions.taskKey, issueId));
    await scan();
    const stopped = await read(runId);
    expect(stopped).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    // Occupy the only slot so delivery commits without launching a provider.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", contextSnapshot: { issueId: other!.id } });
    const runs = await deliver(companyId, issueId, runId, waiting ? wakeId : undefined);
    expect(runs).toMatchObject([{ status: "queued", contextSnapshot: { previousRunId: runId,
      ...(waiting ? { wakeCommentIds: [commentId] } : { wakeReason: "issue_recovery_action_restored", wakeCommentIds: [f.opening] }) } }]);
    if (waiting) {
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      expect(wakes).toMatchObject([{ id: wakeId, status: "queued", runId: runs[0]!.id }]);
    }
    return { ...f, next: runs[0]!, saved: f.saved! };
  }

  async function expectOneSuccessor(f: Awaited<ReturnType<typeof start>>) {
    const { next, saved, providerSessionId, issueId, runId } = f;
    const launch = await admit(next.id, issueId);
    expect(launch).toMatchObject({ sessionId: saved.sessionId, resumeId: saved.sessionId,
      checkpoint: { providerSessionId, identity: { runId: next.id, sessionId: saved.sessionId } } });
    expect(next.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(await actions(issueId)).toMatchObject([{ evidence: { freshContinuation: { sourceRunId: runId, session: "kept" } } }]);
    return launch;
  }

  it.each(["pi_rpc", "codex"] as const)("resumes %s with the one waiting message and fences the old writer", async provider => {
    // Pi's held chat turns are deliberately not stall candidates. Codex exercises Agent Chat.
    const f = await start(provider);
    expect((await read(f.runId)).resultJson?.freshContinuationSupersededAt).toEqual(expect.any(String));
    await expect(issueService(db).update(f.issueId, { title: "late", actorAgentId: f.agentId, actorRunId: f.runId }))
      .rejects.toMatchObject({ details: { code: "agent_run_superseded" } });
    await expectOneSuccessor(f);
  }, 60_000);

  it("resumes the recorded Pi continuation without a saved wake", async () => {
    const f = await start("pi_rpc", false);
    expect((await actions(f.issueId))[0]?.evidence).toMatchObject({ continuationRunId: f.next.id, continuationDelivery: "delivered" });
    await expectOneSuccessor(f);
  }, 60_000);

  it("names the missing task save when only the stalled run has a checkpoint", async () => {
    const f = await start("pi_rpc", true, "unpublished");
    expect(f.next.contextSnapshot?.forceFreshSession).toBe(true);
    const [action] = await actions(f.issueId);
    expect(action?.nextAction).toContain("stalled_session_not_saved");
    expect(action?.nextAction).toContain("The stopped run's conversation was never saved to the task, so it cannot be resumed.");
    expect(action?.nextAction).not.toContain("no longer points");
  }, 60_000);

  it.each(["pointer", "checkpoint"] as const)("starts fresh and names a mismatched %s", async mismatch => {
    const f = await start("pi_rpc", true, mismatch);
    const code = mismatch === "pointer" ? "stalled_session_pointer_mismatch" : "stalled_checkpoint_mismatch";
    expect(f.next.contextSnapshot?.forceFreshSession).toBe(true);
    const launch = await admit(f.next.id, f.issueId);
    expect(launch.sessionId).not.toBe(f.saved.sessionId);
    expect(launch.checkpoint).toBeFalsy();
    const decisions = await actions(f.issueId);
    expect(decisions).toMatchObject([{ nextAction: expect.stringContaining(code),
      evidence: { freshContinuation: { sessionKeepRefusal: { code } } } }]);
    if (mismatch === "pointer")
      expect(decisions[0]?.nextAction).toContain("The task no longer points to the stopped run's saved conversation.");
  }, 60_000);

  it("names a later configuration refusal on the task when the new session starts", async () => {
    const f = await start("pi_rpc");
    expect(f.next.contextSnapshot).not.toHaveProperty("forceFreshSession");
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 }, cloudTrialInference: false } })
      .where(eq(agents.id, f.agentId));
    // The named-start diagnostic is detached. Wait for its actual committed marker, not elapsed time.
    await db.execute(sql`create function notify_named_start() returns trigger as $$ begin
      perform pg_notify('named_start', new.metadata->>'sourceRunId'); return new; end $$ language plpgsql`);
    await db.execute(sql`create trigger notify_named_start after insert or update on issue_comments for each row
      when (new.metadata #>> '{sections,0,rows,0,label}' = 'Reason') execute function notify_named_start()`);
    const marker = Promise.withResolvers<void>();
    const listener = await db.$client.listen("named_start", id => { if (id === f.next.id) marker.resolve(); });
    try {
      const launch = await admit(f.next.id, f.issueId);
      expect(launch.resumeId).toBeNull();
      expect(launch.sessionId).not.toBe(f.saved.sessionId);
      await launch.started();
      await marker.promise;
      const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)))
        .filter(c => c.metadata?.sourceRunId === f.next.id);
      expect(notices).toMatchObject([{ authorType: "system", metadata: { sections: [{ rows: [
        { label: "Reason", value: expect.stringContaining("configuration") }, { label: "Run" },
      ] }] } }]);
    } finally { await listener.unlisten(); }
  }, 60_000);

  it("does not extend the exception to a different run or a reset pointer", async () => {
    const f = await start("pi_rpc");
    const [other] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "queued",
      contextSnapshot: { ...f.next.contextSnapshot, forceFreshSession: false } }).returning();
    expect(await admit(other!.id, f.issueId)).toMatchObject({ resumeId: f.saved.sessionId, checkpoint: null });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
    await db.update(agentTaskSessions).set({ lastRunId: other!.id }).where(eq(agentTaskSessions.taskKey, f.issueId));
    expect(await admit(f.next.id, f.issueId)).toMatchObject({ resumeId: f.saved.sessionId, checkpoint: null });
    expect(f.next.contextSnapshot).not.toHaveProperty("forceFreshSession");
  }, 60_000);

  async function stallAgain(run: Run, issueId: string) {
    await db.update(heartbeatRuns).set({ nextEventSeq: 2 }).where(eq(heartbeatRuns.id, run.id));
    await db.insert(heartbeatRunEvents).values({ companyId: run.companyId, runId: run.id, agentId: run.agentId,
      seq: 1, sourceEventId: "waiting-tool", eventType: "item.started", createdAt: new Date(Date.now() - 10) });
    // Use the product's configurable deadline for a second turn, not a fake clock or a sleep.
    const prior = process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES;
    process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES = "0.00002";
    try { await scan(); }
    finally {
      if (prior === undefined) delete process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES;
      else process.env.PAPERCLIP_STALLED_RUN_STOP_MINUTES = prior;
    }
    expect(await read(run.id)).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    return deliver(run.companyId, issueId, run.id);
  }

  it.each(["inherited", "republished"])("starts fresh from the same %s point, then holds the next stall", async state => {
    const f = await start("pi_rpc");
    const resumed = await expectOneSuccessor(f);
    if (state === "republished") await resumed.publish(f.providerSessionId, "42");
    const fresh = await stallAgain(f.next, f.issueId);
    expect(fresh).toMatchObject([{ status: "queued", contextSnapshot: { forceFreshSession: true, wakeCommentIds: [f.commentId] } }]);
    const action = (await actions(f.issueId)).find(a => a.evidence.runId === f.next.id);
    expect(action).toMatchObject({ nextAction: expect.stringContaining("stalled_again_after_resume"),
      evidence: { executionReconciliation: { runId: f.next.id, outcomeEvidence: expect.any(String) } } });
    const launch = await admit(fresh[0]!.id, f.issueId);
    expect(launch.sessionId).not.toBe(f.saved.sessionId);
    expect(launch.checkpoint).toBeFalsy();
    expect(await stallAgain(fresh[0]!, f.issueId)).toEqual([]);
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const holds = (await actions(f.issueId)).filter(a => a.status === "active");
    expect(holds).toMatchObject([{ ownerType: "board", nextAction: expect.stringContaining("stalled_again_after_fresh") }]);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe("blocked");
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId));
    expect(runs.map(r => r.status)).toEqual(["cancelled", "cancelled", "cancelled"]);
  }, 60_000);

  it.each(["checkpoint", "message", "success"])("resumes again after new progress: %s", async reset => {
    const f = await start("pi_rpc");
    const resumed = await expectOneSuccessor(f);
    await resumed.publish(f.providerSessionId, reset === "checkpoint" ? "43" : "42");
    if (reset === "message") await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: userId, body: "Try a different approach" });
    let current = f.next;
    if (reset === "success") {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.next.id));
      const [followUp] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        status: "queued", contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_monitor_due" } }).returning();
      current = followUp!;
      const launch = await admit(current.id, f.issueId);
      expect(launch.sessionId).toBe(f.saved.sessionId);
      await launch.publish(f.providerSessionId, "42");
    }
    const runs = await stallAgain(current, f.issueId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(await admit(runs[0]!.id, f.issueId)).toMatchObject({ sessionId: f.saved.sessionId,
      checkpoint: { providerSessionId: f.providerSessionId } });
  }, 60_000);

  // The original Stop-retry fixtures have no published checkpoint.
  async function expectFreshWithoutCheckpoint(final: typeof heartbeatRuns.$inferSelect,
    { companyId, runId, commentId, wakeId }: { companyId: string; runId: string; commentId: string; wakeId: string }) {
    // Leave the agent's only slot busy so we can inspect the fresh run's input before execution.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: final.agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId: final.agentId, status: "running", contextSnapshot: { issueId: other!.id } });
    const successors = await deliver(companyId, final.nativeIssueId!, runId, wakeId);
    expect(successors).toMatchObject([{ status: "queued", wakeupRequestId: wakeId,
      contextSnapshot: { previousRunId: runId, forceFreshSession: true, wakeCommentIds: [commentId] } }]);
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes).toMatchObject([{ id: wakeId, status: "queued", runId: successors[0]!.id }]);
    expect(await actions(final.nativeIssueId!)).toMatchObject([{ nextAction: expect.stringContaining("stalled_checkpoint_missing") }]);
  }

  // Returns the first decision's stoppedAt, which no committed change may move.
  async function expectDecisionKept(runId: string) {
    const changes = await db.execute<{ at: string; retained: boolean }>(sql`select decision->>'stoppedAt' as at,
      decision @> lag(decision) over (order by seq) as retained from stop_changes where run_id = ${runId} order by seq`);
    const firstAt = changes[0]!.at;
    expect(firstAt).toEqual(expect.any(String));
    expect(changes.map(row => row.at)).toEqual(changes.map(() => firstAt));
    // Every new version contains the entire preceding decision, including its attempt history.
    for (const change of changes.slice(1)) expect(change.retained).toBe(true);
    return firstAt;
  }

  it.each(["handback", "stop"] as const)("keeps the first decision and delivers once after a failed %s", async failure => {
    const { companyId, runId, commentId, wakeId, progress, addCoordinator } = await stalledTurn();
    const run = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    if (failure === "handback") {
      await addCoordinator();
      await db.execute(sql`alter table agent_wakeup_requests add constraint refuse_handback
        check (not (payload ? 'steeredWakeReleasedFromRun')) not valid`);
      try { await scan(); }
      finally { await db.execute(sql`alter table agent_wakeup_requests drop constraint refuse_handback`); }
    } else {
      await scan();
      await addCoordinator();
    }
    const first = await run();
    expect(first.status).toBe("running");
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake!.status).toBe(failure === "handback" ? "cancelled" : "deferred_issue_execution");
    if (failure === "handback") {
      expect(first.resultJson?.startupCancellation).toBeUndefined();
      expect(first.resultJson?.steeredWakeReleases).toBeUndefined();
    } else {
      expect(first.resultJson?.startupCancellation).toMatchObject({ errorCode: "run_stalled" });
      expect(first.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    }

    await scan();
    const final = await run();
    expect(final).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    await expectFreshWithoutCheckpoint(final, { companyId, runId, commentId, wakeId });
    const firstAt = await expectDecisionKept(runId);
    const evidence = { lastProgressAt: progress.toISOString(), stopThresholdMs: 30 * 60_000 };
    const decision = { ...evidence, stoppedAt: firstAt, quietMs: Date.parse(firstAt) - progress.getTime() };
    const failed = { ...decision, outcome: `${failure}_failed` };
    expect(first.resultJson?.stalledRunStop).toMatchObject({ ...decision, attempts: [failed] });
    expect(final.resultJson?.stalledRunStop).toMatchObject({ ...decision,
      attempts: [failed, { ...evidence, stoppedAt: expect.any(String), quietMs: expect.any(Number), outcome: "stopped" }] });
    expect(final.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    if (failure === "stop") {
      expect(final.resultJson?.cancellation).toEqual(first.resultJson?.cancellation);
      expect(final.resultJson?.startupCancellation).toEqual(first.resultJson?.startupCancellation);
      expect(final.resultJson?.steeredWakeReleases).toEqual(first.resultJson?.steeredWakeReleases);
    }
  }, 60_000);

  it("records that the stop's attempt stopped the run when its separate outcome write fails", async () => {
    const { companyId, runId, commentId, wakeId, progress, addCoordinator } = await stalledTurn();
    await addCoordinator();
    // Refuse only the write that marks the latest attempt `stopped`; every other write stays allowed.
    await db.execute(sql`alter table heartbeat_runs add constraint refuse_stopped_outcome
      check (coalesce(result_json #>> '{stalledRunStop,attempts,-1,outcome}', '') <> 'stopped') not valid`);
    try { await scan(); }
    finally { await db.execute(sql`alter table heartbeat_runs drop constraint refuse_stopped_outcome`); }

    const [final] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(final).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect(final!.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    await expectFreshWithoutCheckpoint(final!, { companyId, runId, commentId, wakeId });
    const firstAt = await expectDecisionKept(runId);
    const decision = { lastProgressAt: progress.toISOString(), stopThresholdMs: 30 * 60_000, stoppedAt: firstAt,
      quietMs: Date.parse(firstAt) - progress.getTime() };
    const stop = final!.resultJson?.stalledRunStop as { attempts: Record<string, unknown>[] };
    expect(stop).toMatchObject({ ...decision, attempts: [decision] });
    // The refused write left the attempt itself without an outcome...
    expect(stop.attempts.at(-1)).not.toHaveProperty("outcome");
    // ...and the Stop's own write still says that this attempt stopped the run.
    expect(final!.resultJson?.stalledRunStopCompleted).toEqual({ attemptStoppedAt: stop.attempts.at(-1)!.stoppedAt, outcome: "stopped" });
  }, 60_000);
});
