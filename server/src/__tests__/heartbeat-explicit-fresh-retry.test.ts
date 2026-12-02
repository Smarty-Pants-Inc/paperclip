// S4 / I5: preserve the person's explicit road through automatic retries.
// Real PostgreSQL, retry scheduling/promotion, preparation and run persistence.
// The only synthetic boundary is adapter execution: it records selected session
// identity and answers a short task without starting a provider or server.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships,
  createDb, heartbeatRunEvents, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { MAX_TURN_CONTINUATION_RETRY_REASON } from "../modules/run-dispatch/index.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { materializeNativeProviderCapacityRetry } from "../services/native-runtime/native-provider-capacity-retry.js";

const adapterType = "explicit_fresh_retry_fixture";
describe("S4 explicit fresh retry", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const captured = new Map<string, AdapterExecutionContext>();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-explicit-fresh-retry-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
    registerServerAdapter({ type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        captured.set(input.runId, input);
        const sessionId = String(input.runtime.sessionId ?? randomUUID());
        if (input.context.postStartRetryCase && !input.context.retryOfRunId) {
          await input.onEvent?.({ eventType: "session.started", payload: { sessionId } });
          return { exitCode: 1, signal: null, timedOut: false, sessionId, sessionParams: { sessionId },
            errorMessage: "Fixture provider stopped after starting its new session",
            errorFamily: input.context.postStartRetryCase === "transient" ? "transient_upstream" : undefined,
            resultJson: input.context.postStartRetryCase === "max-turn" ? { stopReason: "max_turns_exhausted" }
              : { conversationContinuation: "continue_conversation_v1" } };
        }
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, String(input.context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, sessionId,
          sessionParams: { sessionId }, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "S4 bounded fixture", issuePrefix: `F${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values({ id: userId, name: "Fresh choice owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "S4 reader", status: "idle", adapterType,
      adapterConfig: { provider: "pi_rpc", model: "fixture/model", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Reply once; short fitting task", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId });
    const first = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId } });
    expect(first).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!.id));
    expect(finished.status, finished.error ?? undefined).toBe("succeeded");
    expect(finished.sessionIdAfter).toBeTruthy();
    return { companyId, agentId, issueId, userId, first: finished };
  }

  async function nativePreparation(f: Awaited<ReturnType<typeof seed>>, run: typeof heartbeatRuns.$inferSelect,
    prior = f.first) {
    const [storedAgent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const agent = { ...storedAgent, adapterType: "paperclip_runner" };
    const [storedSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const input: HeartbeatSessionPreparationInput = { run, agent,
      task: { context: { ...run.contextSnapshot }, issueRef: { id: f.issueId }, issueContext: null,
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: agent.adapterConfig!, agentIdentity: undefined, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: {} as never,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null,
        selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    };
    // Match real current config, isolating the wake choice from fingerprint drift.
    const baseline = await prepareHeartbeatSession(db, input);
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: prior.sessionIdAfter! }, "fixture/model", baseline.sessionConfigMetadata);
    input.session = { ...input.session, taskSession: { ...storedSession, adapterType: "paperclip_runner",
      sessionDisplayId: prior.sessionIdAfter, lastRunId: prior.id, sessionParamsJson },
      taskSessionDecodedParams: { sessionId: prior.sessionIdAfter! } };
    return prepareHeartbeatSession(db, input);
  }

  it.each([
    { name: "never started", explicit: true, selected: false, completed: false, receipt: false, fresh: true },
    { name: "selected only", explicit: true, selected: true, completed: false, receipt: false, fresh: true },
    { name: "completed ID only", explicit: true, selected: true, completed: true, receipt: false, fresh: false },
    { name: "started receipt only", explicit: true, selected: true, completed: false, receipt: true, fresh: false },
    { name: "automatic force only", explicit: false, selected: false, completed: false, receipt: false, fresh: false },
  ])("capacity retry $name honors the unfulfilled choice", async ({ name, explicit, selected, completed, receipt, fresh }) => {
    const f = await seed();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, nativeIssueId: f.issueId, scopeKind: "issue", invocationSource: "on_demand",
      status: "failed", runtimeMode: "native", nativeSessionId: selected ? f.first.sessionIdAfter : null,
      sessionIdAfter: completed ? f.first.sessionIdAfter : null, errorCode: "native_provider_overloaded",
      finishedAt: new Date(), contextSnapshot: { issueId: f.issueId, responsibleUserId: f.userId,
        forceFreshSession: true, ...(explicit ? { explicitFreshSession: true } : {}) } }).returning();
    if (receipt) await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId,
      runId: source.id, eventType: "session.started", payload: { sessionId: f.first.sessionIdAfter } });
    const retryId = await db.transaction(tx => materializeNativeProviderCapacityRetry({ tx: tx as unknown as typeof db,
      companyId: f.companyId, issueId: f.issueId, runId: source.id, agentId: f.agentId }));
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retryId));
    expect(retry.retryOfRunId).toBe(source.id);
    expect(retry.scheduledRetryReason).toBe("native_provider_overloaded");
    const prepared = await nativePreparation(f, retry);
    console.info("S4-CAPACITY", JSON.stringify({ name, sourceRunId: source.id, retryRunId: retry.id,
      explicit, selected, completed, receipt, explicitFreshSession: retry.contextSnapshot?.explicitFreshSession ?? null,
      nativeReset: prepared.resetTaskSession, nativeSessionBefore: prepared.taskResumeSessionId }));
    expect.soft(retry.contextSnapshot?.explicitFreshSession === true).toBe(fresh);
    expect.soft(prepared.resetTaskSession).toBe(fresh);
    expect.soft(prepared.taskResumeSessionId).toBe(fresh ? null : f.first.sessionIdAfter);
  }, 60_000);

  it.each([
    { name: "completed ID only", completed: true, receipt: false, fresh: false },
    { name: "started receipt only", completed: false, receipt: true, fresh: false },
    { name: "selected native ID is not startup", completed: false, receipt: false, fresh: true },
  ])("$name consumes the fresh choice only after startup", async ({ name, completed, receipt, fresh }) => {
    const f = await seed();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, scopeKind: "issue", invocationSource: "on_demand", status: "failed", runtimeMode: "native",
      nativeSessionId: f.first.sessionIdAfter, sessionIdAfter: completed ? f.first.sessionIdAfter : null,
      errorCode: "adapter_failed", finishedAt: new Date(), contextSnapshot: { issueId: f.issueId,
        responsibleUserId: f.userId, forceFreshSession: true, explicitFreshSession: true } }).returning();
    if (receipt) await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId,
      runId: source.id, eventType: "session.started", payload: { sessionId: f.first.sessionIdAfter } });
    const scheduled = await heartbeat.scheduleBoundedRetry(source.id, { now: new Date(), delayMs: 0 });
    expect(scheduled.outcome, JSON.stringify(scheduled)).toBe("scheduled");
    if (scheduled.outcome !== "scheduled") throw new Error(JSON.stringify(scheduled));
    const prepared = await nativePreparation(f, scheduled.run);
    console.info("S4-STARTUP-BOUNDARY", JSON.stringify({ name, sourceRunId: source.id,
      retryRunId: scheduled.run.id, completed, receipt, explicitFreshSession: scheduled.run.contextSnapshot?.explicitFreshSession ?? null,
      nativeReset: prepared.resetTaskSession, nativeSessionBefore: prepared.taskResumeSessionId }));
    expect.soft(scheduled.run.contextSnapshot?.explicitFreshSession === true).toBe(fresh);
    expect.soft(prepared.resetTaskSession).toBe(fresh);
    expect.soft(prepared.taskResumeSessionId).toBe(fresh ? null : f.first.sessionIdAfter);
  }, 60_000);

  it.each(["max-turn", "transient"] as const)("person fresh then %s after session.started resumes the NEW session", async kind => {
    const f = await seed();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1,
      maxTurnContinuation: { enabled: true, maxAttempts: 2, delayMs: 60_000 } } } }).where(eq(agents.id, f.agentId));
    const started = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, responsibleUserId: f.userId,
        forceFreshSession: true, explicitFreshSession: true, postStartRetryCase: kind } });
    expect(started).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, started!.id));
    expect(source.status, source.error ?? undefined).toBe("failed");
    expect(source.sessionIdBefore).toBeNull();
    expect(source.sessionIdAfter).toBeTruthy();
    expect(source.sessionIdAfter).not.toBe(f.first.sessionIdAfter);
    const startedReceipts = await db.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, source.id), eq(heartbeatRunEvents.eventType, "session.started")));
    expect(startedReceipts).toHaveLength(1);
    expect(startedReceipts[0].payload?.sessionId).toBe(source.sessionIdAfter);
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, source.id));
    expect(retry, JSON.stringify(source.resultJson)).toBeDefined();
    expect(retry.scheduledRetryReason).toBe(kind === "max-turn" ? MAX_TURN_CONTINUATION_RETRY_REASON : "transient_failure");
    const prepared = await nativePreparation(f, retry, source);
    expect.soft(retry.contextSnapshot?.explicitFreshSession).toBeUndefined();
    expect.soft(prepared.resetTaskSession).toBe(false);
    expect.soft(prepared.taskResumeSessionId).toBe(source.sessionIdAfter);
    expect.soft(prepared.previousSessionParams?.sessionId).toBe(source.sessionIdAfter);
    await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await heartbeat.drainActiveRunExecutions();
    const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
    console.info("S4-POST-START", JSON.stringify({ kind, oldSession: f.first.sessionIdAfter, sourceRunId: source.id,
      newSession: source.sessionIdAfter, sessionStartedEventId: startedReceipts[0].id,
      retryRunId: retry.id, retryReason: retry.scheduledRetryReason,
      explicitFreshSession: retry.contextSnapshot?.explicitFreshSession ?? null, nativeReset: prepared.resetTaskSession,
      nativeSessionBefore: prepared.taskResumeSessionId, status: finished.status, error: finished.error,
      sessionBefore: finished.sessionIdBefore, sessionAfter: finished.sessionIdAfter,
      adapterSessionBefore: captured.get(retry.id)?.runtime.sessionId, freshness: finished.resultJson?.configFreshness }));
    expect(finished.status, finished.error ?? undefined).toBe("succeeded");
    expect.soft(finished.sessionIdBefore).toBe(source.sessionIdAfter);
    expect.soft(finished.sessionIdAfter).toBe(source.sessionIdAfter);
    expect.soft(captured.get(retry.id)?.runtime.sessionId).toBe(source.sessionIdAfter);
    expect.soft(finished.resultJson).toMatchObject({ configFreshness: { session: { reset: false, taskSessionReused: true } } });
  }, 60_000);

  it.each([
    { name: "person explicitly fresh", choice: { forceFreshSession: true, explicitFreshSession: true }, fresh: true },
    { name: "ordinary wake control", choice: {}, fresh: false },
    { name: "automatic plain force control", choice: { forceFreshSession: true }, fresh: false },
    { name: "conversation reset control", choice: { forceFreshSession: true, conversationReset: true }, fresh: true },
  ])("$name persists the selected session through two automatic retries", async ({ name, choice, fresh }) => {
    const f = await seed();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    // A never-started person-admitted wake, matching S4's source shape. Whether
    // it should have been scheduled at all (S1) is deliberately not this test.
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, scopeKind: "issue", invocationSource: "on_demand", status: "cancelled",
      errorCode: "issue_terminal_status", sessionIdBefore: f.first.sessionIdAfter,
      finishedAt: new Date(), contextSnapshot: { issueId: f.issueId, responsibleUserId: f.userId, ...choice } }).returning();
    let previous = source;
    for (let generation = 1; generation <= 2; generation++) {
      const scheduled = await heartbeat.scheduleBoundedRetry(previous.id, { now: new Date(), delayMs: 0 });
      expect(scheduled.outcome, JSON.stringify(scheduled)).toBe("scheduled");
      if (scheduled.outcome !== "scheduled") throw new Error(JSON.stringify(scheduled));
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, scheduled.run.id));
      const prepared = await nativePreparation(f, retry);
      console.info("S4-PREPARATION", JSON.stringify({ name, generation, sourceRunId: previous.id, retryRunId: retry.id,
        forceFreshSession: retry.contextSnapshot?.forceFreshSession ?? null,
        explicitFreshSession: retry.contextSnapshot?.explicitFreshSession ?? null,
        nativeReset: prepared.resetTaskSession, nativeSessionBefore: prepared.taskResumeSessionId }));
      expect.soft(retry.contextSnapshot?.explicitFreshSession === true).toBe(choice.explicitFreshSession === true);
      expect.soft(prepared.resetTaskSession).toBe(fresh);
      expect.soft(prepared.taskResumeSessionId).toBe(fresh ? null : f.first.sessionIdAfter);
      expect.soft(prepared.previousSessionParams?.sessionId ?? null).toBe(fresh ? null : f.first.sessionIdAfter);
      if (generation === 1) {
        // Match S4's two never-started predecessors. No dispatched work is
        // relabelled as safe to repeat; the legacy reconciliation gate stays on.
        [previous] = await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "issue_terminal_status", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, retry.id)).returning();
        continue;
      }
      await heartbeat.promoteDueScheduledRetries();
      await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await heartbeat.drainActiveRunExecutions();
      const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
      const execution = captured.get(retry.id);
      console.info("S4-ROW", JSON.stringify({ name, generation, sourceRunId: previous.id, retryRunId: retry.id,
        originalSessionId: f.first.sessionIdAfter, forceFreshSession: retry.contextSnapshot?.forceFreshSession ?? null,
        explicitFreshSession: retry.contextSnapshot?.explicitFreshSession ?? null,
        nativeReset: prepared.resetTaskSession, nativeSessionBefore: prepared.taskResumeSessionId,
        nativePreviousParams: prepared.previousSessionParams, status: finished.status, error: finished.error,
        sessionBefore: finished.sessionIdBefore, sessionAfter: finished.sessionIdAfter,
        adapterSessionBefore: execution?.runtime.sessionId, freshness: finished.resultJson?.configFreshness }));
      expect(finished.status, finished.error ?? undefined).toBe("succeeded");
      expect(execution).toBeDefined();
      expect.soft(finished.sessionIdBefore).toBe(fresh ? null : f.first.sessionIdAfter);
      expect.soft(execution!.runtime.sessionId).toBe(fresh ? null : f.first.sessionIdAfter);
      expect.soft(finished.resultJson).toMatchObject({ configFreshness: { session: { reset: fresh, taskSessionReused: !fresh } } });
    }
  }, 60_000);
});
