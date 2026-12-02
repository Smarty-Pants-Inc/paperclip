// S4 / I5: preserve the person's explicit road through automatic retries.
// Real PostgreSQL, retry scheduling/promotion, preparation and run persistence.
// The only synthetic boundary is adapter execution: it records selected session
// identity and answers a short task without starting a provider or server.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships,
  createDb, heartbeatRunEvents, heartbeatRuns, issues, agentWakeupRequests, nativeRunFinalizations, nativeRunResults, issueComments, completionContracts, startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { MAX_TURN_CONTINUATION_RETRY_REASON } from "../modules/run-dispatch/index.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { materializeNativeProviderCapacityRetry } from "../services/native-runtime/native-provider-capacity-retry.js";

import { requestTaskRetry } from "../services/task-retry.js";
import { retryStartsFresh } from "../services/fresh-continuation-retry-fold.js";
import { assertNativeTurnCommandBound } from "../services/native-runtime/native-turn-budget.js";
import { assertNativeRetainedSandboxBinding } from "../services/native-runtime/native-controller-recovery.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { NATIVE_FRESH_SESSION_MARKER } from "../services/native-runtime/continued-session.js";
import { isWarmRecoveryRefusal, sessionCannotContinue, sizeRefusalSessionCannotContinue } from "../services/native-runtime/continued-session.js";
import { instanceSettingsService } from "../services/instance-settings.js";
const adapterType = "gate6_reset_fixture";
describe("gate6 post-attach size refusal person Retry", () => {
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

  async function refusedSource(f: Awaited<ReturnType<typeof seed>>, attached = true, code = "native_turn_prompt_exceeds_command_bound") {
    let refusal: unknown;
    try { assertNativeTurnCommandBound("turn.start", { text: "x".repeat(600000) }); } catch (error) { refusal = error; }
    expect(refusal).toMatchObject({ code: "native_turn_prompt_exceeds_command_bound" });
    await db.update(issues).set({ status: "blocked", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
    const [source] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, nativeIssueId: f.issueId, scopeKind: "issue", status: "failed", runtimeMode: "native",
      nativeSessionId: f.first.sessionIdAfter, sessionIdBefore: f.first.sessionIdAfter,
      errorCode: code, error: String(refusal), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId },
    }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId,
      runId: source.id, phase: "terminal_failure", failureCode: code });
    if (attached) await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId,
      runId: source.id, eventType: "session.resumed", nativeSource: { sourceInstanceId: source.id, sourceEventId: `${source.id}:attached`,
        sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: { eventType: "session.resumed" } },
      payload: { sessionId: f.first.sessionIdAfter } });
    // Preserve real native prior-session evidence for notice publication.
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: f.issueId,
      nativeSessionId: f.first.sessionIdAfter }).where(eq(heartbeatRuns.id, f.first.id));
    await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId, runId: f.first.id,
      eventType: "session.started", nativeSource: { sourceInstanceId: f.first.id, sourceEventId: `${f.first.id}:started`,
        sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: { eventType: "session.started" } }, payload: { sessionId: f.first.sessionIdAfter } });
    return source;
  }

  it.each(["native_turn_prompt_exceeds_command_bound", "command_payload_too_large"])("person Retry of attached %s resets exactly once and says New session", async code => {
    const f = await seed(), source = await refusedSource(f, true, code);
    const [attached] = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, source.id), eq(heartbeatRunEvents.eventType, "session.resumed")));
    expect(attached.sourceEventId).toBe(`${source.id}:attached`);
    // Use the real guard unchanged: this exact source cannot resume its retained sandbox.
    await expect(assertNativeRetainedSandboxBinding(db, { companyId: f.companyId, issueId: f.issueId,
      runId: source.id, target: { kind: "remote", transport: "sandbox", providerKey: "fixture",
        environmentId: randomUUID(), leaseId: randomUUID(), remoteCwd: "/workspace",
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "fixture-box" } } as never,
    })).rejects.toThrow("native_controller_recovery_missing_evidence:retained_sandbox_binding");
    // Occupy another task's slot so normal production admission persists one queued run
    // without starting an application server/provider. Preparation is exercised below.
    const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Occupied slot", status: "in_progress", assigneeAgentId: f.agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: other.id,
      status: "running", contextSnapshot: { issueId: other.id } });
    const key = randomUUID(), input = { db, companyId: f.companyId, issueId: f.issueId, actorId: f.userId,
      observedRunId: source.id, idempotencyKey: key, actorSource: "local_implicit" as const };
    const receipt = await requestTaskRetry(input);
    expect(receipt.accepted).toBe(true);
    const [intent] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(intent.payload?.taskRetry).toMatchObject({ sourceRunId: source.id });
    await heartbeat.resumeTaskRetry(f.companyId, receipt.requestId!);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(wake.runId, JSON.stringify(wake)).toBeTruthy();
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
    expect(retry.contextSnapshot?.previousRunId).toBe(source.id);
    const prepared = await nativePreparation(f, retry);
    console.info("G6-RETRY", JSON.stringify({ code, sourceRunId: source.id, retrySourceRunId: (intent.payload?.taskRetry as Record<string, unknown>).sourceRunId,
      retryRunId: retry.id, oldSessionId: f.first.sessionIdAfter, explicitFreshSession: retry.contextSnapshot?.explicitFreshSession ?? null,
      reset: prepared.resetTaskSession, sessionBefore: prepared.taskResumeSessionId }));
    expect.soft(retry.contextSnapshot?.explicitFreshSession).toBe(true);
    expect.soft(prepared.resetTaskSession).toBe(true);
    expect.soft(prepared.taskResumeSessionId).toBeNull();
    // A selected reset is not a started session. Publish the real startup receipt
    // through the production port, then verify its person-visible notice, once.
    if (prepared.taskResumeSessionId === null) {
      const sessionId = randomUUID(), runnerId = randomUUID(), contractId = randomUUID(), sha = "g6-fixture-contract";
      await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId,
        revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "g6", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", createdByActorType: "system", createdByActorId: "g6",
        contractJson: { revision: "1", objective: "Reply once", criteria: [] }, canonicalSha256: sha });
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: f.issueId,
        nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: sha,
        sessionIdBefore: null }).where(eq(heartbeatRuns.id, retry.id));
      const identity = { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: retry.id, sessionId };
      const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId,
        completionContractSha256: sha, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "g6-control" });
      await port.openRun({ identity, backendKind: "fixture", sourceInstanceId: runnerId });
      const event = { schema: "paperclip.prp.event.v1" as const, schemaVersion: 1 as const,
        sourceEventId: `${runnerId}:1`, sourceInstanceId: runnerId, sourceSeq: 1, sourceKind: "runner" as const,
        runId: retry.id, normalizedSessionId: sessionId, eventType: "session.started", priority: 0,
        emittedAt: new Date().toISOString(), payload: {} };
      await port.appendEvent(event); await port.appendEvent(event);
      const markers = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)))
        .filter(comment => comment.body === NATIVE_FRESH_SESSION_MARKER);
      expect(markers).toHaveLength(1);
      expect(markers[0].metadata).toMatchObject({ sourceRunId: retry.id });
      console.info("G6-NOTICE", JSON.stringify({ retryRunId: retry.id, sessionId, commentId: markers[0].id, body: markers[0].body }));
    }
    expect(await requestTaskRetry(input)).toMatchObject({ requestId: receipt.requestId, accepted: true });
    await heartbeat.resumeTaskRetry(f.companyId, receipt.requestId!);
    const successors = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId)))
      .filter(run => run.contextSnapshot?.taskRetryRequestId === receipt.requestId);
    expect(successors.map(run => run.id)).toEqual([retry.id]);
  }, 60_000);

  it.each([
    { name: "before attach", attached: false, code: "native_turn_prompt_exceeds_command_bound", chat: false },
    { name: "ordinary failure", attached: true, code: "adapter_failed", chat: false },
    { name: "chat explicitly excluded", attached: true, code: "native_turn_prompt_exceeds_command_bound", chat: true },
  ])("does not make $name a fresh person Retry", async ({ attached, code, chat }) => {
    const f = await seed(), source = await refusedSource(f, attached, code);
    if (chat) await db.update(issues).set({ originKind: "chat_channel" }).where(eq(issues.id, f.issueId));
    expect(await retryStartsFresh(db, { companyId: f.companyId, issueId: f.issueId, sourceRunId: source.id })).toBe(false);
  }, 60_000);

  it.each(["missing finalization", "legacy", "accepted result"])("does not reset on $0 evidence", async kind => {
    const f = await seed(), source = await refusedSource(f);
    if (kind === "missing finalization") await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, source.id));
    if (kind === "legacy") await db.update(heartbeatRuns).set({ runtimeMode: "legacy" }).where(eq(heartbeatRuns.id, source.id));
    if (kind === "accepted result") {
      const contractId = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId,
        revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "g6", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", createdByActorType: "system", createdByActorId: "g6", contractJson: {}, canonicalSha256: "g6-control" });
      await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, source.id));
      const [result] = await db.insert(nativeRunResults).values({ companyId: f.companyId, issueId: f.issueId,
        runId: source.id, completionContractId: contractId, serverFingerprint: "g6", schemaStatus: "accepted", resultJson: {}, canonicalSha256: "g6" }).returning();
      await db.update(nativeRunFinalizations).set({ resultId: result.id }).where(eq(nativeRunFinalizations.runId, source.id));
    }
    expect(await retryStartsFresh(db, { companyId: f.companyId, issueId: f.issueId, sourceRunId: source.id })).toBe(false);
  }, 60_000);

  it.each(["issue_recovery_action_restored", "ordinary automatic forceFresh"])("$0 still resumes a continuable session", async reason => {
    const f = await seed();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, status: "queued", contextSnapshot: { issueId: f.issueId, forceFreshSession: true,
        wakeReason: reason, previousRunId: f.first.id } }).returning();
    const prepared = await nativePreparation(f, run);
    expect(prepared.resetTaskSession).toBe(false);
    expect(prepared.taskResumeSessionId).toBe(f.first.sessionIdAfter);
    console.info("G6-CONTROL", JSON.stringify({ reason, sessionBefore: prepared.taskResumeSessionId, reset: prepared.resetTaskSession }));
  }, 60_000);

  it("automatic warm recovery never resets for a post-attach size refusal, even with full evidence and auto-fresh enabled", async () => {
    await instanceSettingsService(db).updateExperimental({ autoFreshSessionOnRecovery: true });
    expect((await instanceSettingsService(db).getExperimentalReadOnly()).autoFreshSessionOnRecovery).toBe(true);
    try {
      for (const code of ["native_turn_prompt_exceeds_command_bound", "command_payload_too_large"]) {
        const f = await seed(), source = await refusedSource(f, true, code);
        // Both shared predicates see ALL H evidence, not merely preparation's narrow projection.
        const previous = { ...source, sessionAttached: true, finalizationPhase: "terminal_failure", resultId: null };
        expect(await sizeRefusalSessionCannotContinue(db, f.companyId, source.id)).toBe(true);
        expect(isWarmRecoveryRefusal(previous)).toBe(false); // preparation :307
        expect(sessionCannotContinue(previous)).toBe(false); // preparation :359
        for (const road of [{ wakeReason: "issue_recovery_action_restored" }, { source: "execution.reconciled" }]) {
          const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
            issueId: f.issueId, status: "queued", contextSnapshot: { issueId: f.issueId,
              forceFreshSession: true, previousRunId: source.id, ...road } }).returning();
          // The task-session pointer retains S although the failed source has no completion ID.
          const prepared = await nativePreparation(f, run, { ...source, sessionIdAfter: f.first.sessionIdAfter });
          expect(prepared.resetTaskSession).toBe(false);
          expect(prepared.taskResumeSessionId).toBe(f.first.sessionIdAfter);
          const [persisted] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
          expect(persisted.contextSnapshot?.warmRecoveryFreshSession).toBeUndefined();
          console.info("H2-AUTOMATIC", JSON.stringify({ code, road, previousRunId: source.id, runId: run.id,
            autoFreshSessionOnRecovery: true, sharedCannotContinue: sessionCannotContinue(previous),
            warmRecoveryRefusal: isWarmRecoveryRefusal(previous), reset: prepared.resetTaskSession,
            sessionBefore: prepared.taskResumeSessionId, oldSessionId: f.first.sessionIdAfter }));
        }
      }
    } finally {
      await instanceSettingsService(db).updateExperimental({ autoFreshSessionOnRecovery: false });
    }
  }, 60_000);
});
