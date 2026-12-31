import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { chatTaskHandoffs, issueRelations, issueThreadInteractions, workAssessments, agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, heartbeatRuns,
  issues, issueTreeHolds, statusDecisionEffects, statusDecisions } from "@paperclipai/db";
import { attentionService, invalidateAttentionSummaryCache } from "../services/attention.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { admitPersonStop } from "../services/native-runtime/native-person-stop-delivery.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";

// Pi's first turn, captured at turn/completed with a synthetic provider. Only
// rawStopReason=refusal carries this code; an ordinary 400 is not a refusal.
const failures = {
  policy: { code: "provider_policy_refusal", message: "Provider declined this request.", providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: "Provider declined this request.", providerCode: "provider_policy_refusal", retryability: "requires_action" } },
  // OpenAI's own words for a request it stopped. The Pi driver types them by the same sentence.
  flag: { code: "provider_policy_refusal", message: FLAGGED, providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: FLAGGED, providerCode: "provider_policy_refusal", retryability: "requires_action" } },
  ordinary: { code: "pi_provider_error", message: '400 {"error":{"type":"invalid_request_error"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: '400 {"error":{"type":"invalid_request_error"}}', retryability: "requires_action" } },
  overload: { code: "pi_provider_error", message: '529 {"error":{"type":"overloaded_error"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "overloaded",
    message: '529 {"error":{"type":"overloaded_error"}}', retryability: "transient" } },
  model: { code: "pi_provider_error", message: '404 {"error":{"code":"model_not_found"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "model_unavailable",
    message: '404 {"error":{"code":"model_not_found"}}', retryability: "requires_action" } },
};

const flag = "This content was flagged for possible cybersecurity risk.";

describeEmbeddedPostgres("a provider refused a task turn", () => {
  const fixture = nativeRestartFixture();
  afterEach(() => { vi.unstubAllEnvs(); });
  const continues = ["flag after output", "ordinary", "overload", "other turn"] as const;
  // A first flag never starts work on a task that something else holds, or that another run has taken over.
  const heldFlags = { "flag, blocked": "blocked", "flag, backlog": "backlog", "flag, in review": "in_review",
    "flag, paused": "in_progress", "flag, taken over": "in_progress" } as const;
  const heldNames = Object.keys(heldFlags) as (keyof typeof heldFlags)[];
  it.each(["policy", "flag", "zero output", "earlier turn", "after output", "second call", "after tool", "after text", "reasoning", "usage report",
    "incomplete usage", ...continues, "model", "new owner", "board block", "subtask block", "Stop", "flag again", ...heldNames,
    "coding refusal", "coding refusal after output", "coding ordinary", "coding human", "coding Claude", "coding without a limit"] as const)("commits one decision: %s", async scenario => {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun(randomUUID());
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const coding = scenario.startsWith("coding "), group = randomUUID(), peer = randomUUID();
    const model = !coding ? "fixture/model" : scenario === "coding Claude" ? "fixture/claude-test" : "fixture/gpt-test";
    if (coding) {
      vi.stubEnv("PAPERCLIP_CODING_PROVIDER_CHOICE", "true");
      vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "50");
      await instanceSettingsService(db).updateGeneral({ runSlotsByModel: { gpt: scenario === "coding without a limit" ? null : 5 } });
      await db.insert(agents).values({ id: peer, companyId, role: "engineer", status: "idle", name: peer,
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "fixture/claude-test", piRpcThinkingLevel: "high" },
        metadata: { codingGroup: group } });
    }
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model }, metadata: coding ? { codingGroup: group } : null })
      .where(eq(agents.id, agentId));
    const [issue] = await db.update(issues).set({ responsibleUserId: userId,
      createdByUserId: !coding || scenario === "coding human" ? userId : null }).where(eq(issues.id, issueId)).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const { normalizedSessionId: sessionId, runnerInstanceId: sourceInstanceId, turnId } = native;
    const execution = buildNativeExecutionInput({ companyId, runId, agentId, issue: issue!, taskPrompt: "Prepare the report.",
      workspace: { id: runId, cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId,
      provider: "pi_rpc", model, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: contract!.schemaVersion,
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", responsibleUserId: userId, ...(coding ? { startedAt: new Date() } : {}),
      runnerProfileJson: { ...preparedProfile, provider: "pi_rpc", nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    if (scenario === "flag again") {
      // This run is the one automatic continuation of a turn that failed before it.
      const wake = { companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_status_changed", requestedByActorType: "system" as const };
      const [intent] = await db.insert(agentWakeupRequests).values({ ...wake, status: "completed", requestedByActorId: "native-status-committer",
        payload: { issueId, retryCause: "native_run_failed" } }).returning();
      const [receipt] = await db.insert(agentWakeupRequests).values({ ...wake, status: "claimed", runId,
        requestedByActorId: `native-status-wake-dispatch:${intent!.id}`, payload: { issueId } }).returning();
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await db.update(heartbeatRuns).set({ wakeupRequestId: receipt!.id,
        contextSnapshot: { ...current!.contextSnapshot, nativeStatusWakeIntentId: intent!.id } }).where(eq(heartbeatRuns.id, runId));
    }
    const identity = { companyId, agentId, runId, issueId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
    const error = scenario === "coding ordinary" ? failures.ordinary : scenario === "ordinary" || scenario === "overload" || scenario === "model" || scenario === "flag" ? failures[scenario]
      : scenario === "flag after output" || scenario === "coding refusal after output" ? { ...failures.policy, message: flag, providerFailure: { ...failures.policy.providerFailure, message: flag } }
      : scenario.startsWith("flag") ? failures.flag : failures.policy;
    let sourceSeq = 0;
    const append = async (eventType: PrpEvent["eventType"], payload: Record<string, unknown>,
      eventTurn = scenario === "other turn" ? "other" : turnId) => {
      sourceSeq++;
      expect((await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId,
        runId, normalizedSessionId: sessionId, turnId: eventTurn, eventType, payload,
        sourceSeq, sourceEventId: `${sourceInstanceId}:${runId}:${sourceSeq}`, priority: 0, emittedAt: new Date().toISOString(),
      })).disposition).toBe("committed");
    };
    // The proxy reports totals so far in this turn, not the last call's tokens.
    const usage = (requests: number, outputTokens: number, eventTurn = turnId) => {
      const runDelta = { requests, inputTokens: 128 * requests, outputTokens, cacheReadTokens: 0, cacheWriteTokens: 0,
        activeSeconds: 0, providerCostUsd: 0 };
      if (scenario === "usage report") return append("usage.reported", { provider: "pi_rpc", model: "fixture/model", cumulative: runDelta, runDelta, runDeltaAvailable: true }, eventTurn);
      return append("item.completed", { kind: "usage", usage: { total: runDelta, runDelta, runDeltaComplete: scenario !== "incomplete usage" } }, eventTurn);
    };
    if (scenario === "earlier turn") {
      await append("turn.started", {}, "earlier");
      await usage(1, 12, "earlier");
      await append("turn.completed", {}, "earlier");
    }
    await append("turn.started", {});
    if (scenario === "after output" || scenario === "coding refusal after output" || scenario === "flag after output" || scenario === "usage report") await usage(1, 5_246);
    if (scenario === "zero output" || scenario === "incomplete usage") await usage(1, 0);
    if (scenario === "second call") await usage(2, 0);
    if (scenario === "reasoning") await append("item.delta", { kind: "reasoning", channel: "summary", text: "Checking" });
    if (scenario === "after text") await append("item.completed", { kind: "agentMessage", text: "Started the report.", channel: "progress" });
    if (scenario === "after tool") {
      const tool = { schema: "paperclip.tool.execution.v1", executionId: randomUUID(), transport: "builtin", operation: "read", name: "read",
        output: null, outputBytes: 0, outputTruncated: false, outputDigest: null };
      await append("tool.execution.started", { ...tool, status: "running" });
      await append("tool.execution.completed", { ...tool, status: "completed" });
    }
    await append("turn.failed", { status: "failed", error });
    await port.completeRun({ turnId, callerResultId: randomUUID(), result: { ...CONTROL_PLANE_CONFORMANCE_RESULT,
      reportedWorkDisposition: "needs_review", summary: "The first turn failed.", evidence: [], verification: [], attentionRequests: [],
      completionClaim: { contractRevision: native.completionContract.revision, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "unknown", evidenceRefs: [] }],
        remainingWork: [{ description: "Prepare the report", blocksCompletion: true }] } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" } });
    if (scenario === "new owner") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: userId }).where(eq(issues.id, issueId));
    const board = { owner: "board" as const, action: "Wait for sign-off." };
    if (scenario === "board block") await db.update(issues).set({ status: "blocked", unblockDescriptor: board }).where(eq(issues.id, issueId));
    // A block that asks nobody: without the refusal's card a person would never learn that only they can go on.
    if (scenario === "subtask block") await db.update(issues).set({ status: "blocked", unblockDescriptor: null, blockedTransitionAt: new Date() }).where(eq(issues.id, issueId));
    if (scenario === "Stop") {
      const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(await admitPersonStop(db, running!, { pressedAt: new Date().toISOString(), userId, requestId: null }))
        .toMatchObject({ kind: "finalization" });
    }
    const heldStatus = heldNames.some(name => name === scenario) ? heldFlags[scenario as keyof typeof heldFlags] : null;
    if (heldStatus && heldStatus !== "in_progress") {
      await db.update(issues).set({ status: heldStatus, ...(heldStatus === "blocked" ? { unblockDescriptor: board } : {}) }).where(eq(issues.id, issueId));
    }
    if (scenario === "flag, paused") await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: "active" });
    if (scenario === "flag, taken over") {
      // Another run claims the task after the finalizer read it and before the locked decision. Its claim changes no status version.
      const successor = randomUUID();
      await db.insert(heartbeatRuns).values({ id: successor, companyId, agentId, status: "queued", contextSnapshot: { issueId, taskId: issueId } });
      const trigger = `taken_over_${successor.replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${trigger}() returns trigger language plpgsql as $$begin
        update issues set execution_run_id = '${successor}' where id = '${issueId}';
        return NEW; end $$`));
      await db.execute(sql.raw(`create trigger ${trigger} after update of phase on native_run_finalizations for each row
        when (NEW.run_id = '${runId}' and NEW.phase = 'arbitrating') execute function ${trigger}()`));
    }
    for (let pass = 0; pass < 2; pass++) await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    if (scenario !== "other turn") expect(run!.resultJson?.providerFailure).toMatchObject(error.providerFailure);
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decisions).toHaveLength(1);
    const decision = decisions[0]!;
    const effects = await db.select().from(statusDecisionEffects).where(eq(statusDecisionEffects.decisionId, decision.id));
    const retries = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `native-status:${decision.id}:retry`)));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (coding) {
      if (!scenario.startsWith("coding refusal")) {
        expect(task!.assigneeAgentId).toBe(agentId);
        expect(await db.$count(agentWakeupRequests, eq(agentWakeupRequests.agentId, peer))).toBe(0);
        return;
      }
      expect(decision).toMatchObject({ reasonCode: "coding_provider_handoff", applicationState: "applied" });
      expect(task).toMatchObject({ assigneeAgentId: peer, status: "in_progress", unblockDescriptor: null,
        assigneeAdapterOverrides: { adapterConfig: { model: "fixture/claude-test", piRpcThinkingLevel: "high" } } });
      expect(retries).toHaveLength(0);
      const [intent] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, peer));
      const limits = (claude: number) => instanceSettingsService(db).updateGeneral({
        runSlotsByModel: { gpt: 5, claude, claudeHelpers: 1 },
      });
      await limits(0);
      const deps = createHeartbeatQueueTestDependencies(db);
      deps.getAgent.mockImplementation(async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
      deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
      const queue = createHeartbeatQueue(db, deps);
      for (let n = 0; n < 2; n++) await queue.dispatchPendingNativeStatusWakeups({ companyId, requestId: intent!.id });
      while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]);
      const turns = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, peer));
      const wakes = await db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason, error: agentWakeupRequests.error,
        runId: agentWakeupRequests.runId }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, peer));
      expect(wakes).toEqual(expect.arrayContaining([expect.objectContaining({ status: "queued", runId: expect.any(String) })]));
      expect(await turns()).toMatchObject([{ agentId: peer, status: "queued", sessionIdBefore: null, retryOfRunId: null,
        contextSnapshot: { forceFreshSession: true } }]);
      await limits(2);
      await queue.resumeQueuedRunsAfterDrain();
      while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]);
      expect(await turns()).toMatchObject([{ agentId: peer, issueId, status: "running" }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.agentId, peer));
      return;
    }
    if (continues.some(name => name === scenario)) {
      expect(decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
      expect(retries).toHaveLength(1);
      expect(task!.status).toBe("in_progress");
      if (scenario === "flag after output") {
        expect(retries[0]?.payload).toMatchObject({ retryCause: "native_run_failed" });
        const [blocked] = await db.update(issues).set({ status: "blocked", unblockDescriptor: board }).where(eq(issues.id, issueId)).returning();
        expect(await taskInterruptionPresentation(db, blocked!)).toMatchObject({ canRetry: true });
      }
      return;
    }
    expect.soft(retries.map(row => row.reason)).toEqual([]);
    if (heldStatus) {
      expect.soft(decision.reasonCode).toBe(scenario === "flag, taken over" ? "provider_failure_authority_superseded" : "provider_policy_refusal");
      // A paused task that is in progress gets the refusal's block, like any other typed refusal.
      if (scenario !== "flag, paused") expect(task).toMatchObject({ status: heldStatus, unblockDescriptor: heldStatus === "blocked" ? board : null });
      return;
    }
    if (scenario === "new owner" || scenario === "Stop" || scenario === "board block") {
      expect(task).toMatchObject(scenario === "board block" ? { status: "blocked", unblockDescriptor: board }
        : { status: "in_progress", assigneeUserId: scenario === "new owner" ? userId : null, unblockDescriptor: null });
      return;
    }
    expect.soft(effects.filter(e => e.effectKind === "bind_blocker")).toHaveLength(1);
    expect.soft(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    if (scenario === "model") {
      expect(decision.reasonCode).toBe("native_provider_model_rejected");
      expect(task!.unblockDescriptor?.action).toContain("Choose a supported model");
      return;
    }
    expect(await taskInterruptionPresentation(db, task!)).toMatchObject({ canRetry: false,
      providerFailure: { providerCode: "provider_policy_refusal" } });
    expect.soft(decision.reasonCode).toBe("provider_policy_refusal");
    expect.soft(task!.unblockDescriptor?.action ?? "").toMatch(/^The AI provider refused this work\. Write on the task what to change.*choose another model/);
    expect(task!.unblockDescriptor?.action ?? "").not.toMatch(/retry/i);
    const feed = await attentionService(db).list(companyId, { userId, view: "all" });
    expect(feed.items.filter(item => item.subject.id === issueId && item.sourceKind === "blocker_attention" &&
      item.dedupKey.startsWith("blocked-owner:"))).toMatchObject([{ whyNow: task!.unblockDescriptor?.action }]);

    if (scenario !== "policy") return;

    // Exercise the actual refusal receipt above. A second task waits on this
    // one, so the owner and the terminal blocker are one badge obligation.
    const setting = "PAPERCLIP_REFUSED_TASK_CARD_DELAY_COMPANY_IDS";
    const first = decision.appliedAt!.getTime();
    const hour = first + 60 * 60_000;
    const both = ["blocked-owner", "blocker"];
    const change = (values: Partial<typeof issues.$inferInsert>) =>
      db.update(issues).set(values).where(eq(issues.id, issueId));
    const waitingId = randomUUID(), questionId = randomUUID();
    await db.insert(issues).values({ companyId, id: waitingId, title: "Assemble the report", status: "blocked",
      createdByAgentId: agentId, assigneeAgentId: agentId, responsibleUserId: userId, blockedTransitionAt: new Date() });
    await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: waitingId, type: "blocks" });

    const check = async (at: number, placement: "mine" | "company" | "closed", extra = 0) => {
      const svc = attentionService(db, { now: () => at });
      const deadline = placement === "company" ? new Date(hour).toISOString() : undefined;
      const badge = (placement === "mine" ? 1 : 0) + extra;
      for (const view of ["mine", "company"] as const) {
        const page = await svc.list(companyId, { userId, view });
        const cards = page.items.filter(item => item.subject.id === issueId && item.sourceKind === "blocker_attention");
        expect.soft(cards.map(item => item.dedupKey.split(":")[0]).sort(), view).toEqual(view === placement ? both : []);
        if (extra && view === "mine") {
          expect.soft(page.items.some(item => item.sourceKind === "issue_thread_interaction" && item.subject.id === questionId)).toBe(true);
        }
        expect.soft(page.deskBadgeCount).toBe(badge);
        expect.soft(page.nextSnoozeAt).toBe(deadline);
      }
      const summary = await svc.summary(companyId, { userId });
      expect.soft(summary.deskBadgeCount).toBe(badge);
      expect.soft(summary.nextSnoozeAt).toBe(deadline);
    };
    const before = async (placement: "mine" | "company" | "closed", extra = 0) => {
      // Direct fixture writes don't publish the normal invalidation events.
      invalidateAttentionSummaryCache(db, companyId);
      await check(hour - 60_000, placement, extra);
    };
    vi.stubEnv(setting, companyId);
    await before("mine"); // A person made it.
    await change({ createdByUserId: null, createdByAgentId: agentId, originKind: "routine_execution" });
    await before("mine");
    await change({ originKind: "manual" });
    const otherCompany = randomUUID();
    await db.insert(companies).values({ id: otherCompany, name: "Other", issuePrefix: "OTH" });
    for (const off of [undefined, "", otherCompany]) {
      vi.stubEnv(setting, off);
      await before("mine");
    }
    vi.stubEnv(setting, ` , ${otherCompany}, ${companyId} `);
    await change({ unblockDescriptor: board });
    await before("mine");
    await change({ unblockDescriptor: { owner: { userId }, action: task!.unblockDescriptor!.action } });
    await before("mine");
    await change({ unblockDescriptor: task!.unblockDescriptor });
    await db.update(statusDecisions).set({ applicationState: "proposed" }).where(eq(statusDecisions.id, decision.id));
    await before("mine");
    await db.update(statusDecisions).set({ applicationState: "applied" }).where(eq(statusDecisions.id, decision.id));
    await before("company");
    await check(hour + 1, "mine");

    // A second refusal, fifty minutes later, must not buy a second hour.
    const later = new Date(first + 50 * 60_000);
    const [assessment] = await db.select().from(workAssessments).where(eq(workAssessments.id, decision.assessmentId));
    const assessmentId = randomUUID();
    await db.insert(workAssessments).values({ ...assessment!, id: assessmentId, inputDigest: randomUUID(), createdAt: later });
    const again = { owner: "board" as const, action: "The provider declined the second turn." };
    await db.insert(statusDecisions).values({ ...decision, id: randomUUID(), assessmentId, decisionVersion: decision.decisionVersion + 1,
      decisionDigest: randomUUID(), createdAt: later, appliedAt: later, decisionJson: { ...decision.decisionJson, unblockDescriptor: again } });
    await change({ blockedTransitionAt: later, unblockDescriptor: again });
    await before("company");
    // Cross the boundary inside the summary cache TTL, without invalidation.
    invalidateAttentionSummaryCache(db, companyId);
    await check(hour - 1, "company");
    await check(hour, "mine");

    // The agent finished its chat turn after handing off a part. The
    // in-progress parent has no live run and waits for that part.
    const [chat] = await db.insert(issues).values({ companyId, title: "Report chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", createdByUserId: userId }).returning();
    const [parent] = await db.insert(issues).values({ companyId, title: "Report", status: "in_progress",
      createdByAgentId: agentId, assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, agentId, taskId: parent!.id, conversationId: chat!.id, sessionGeneration: 0 });
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: parent!.id, finishedAt: new Date(first), resultJson: { reportedWorkDisposition: "yielded" } });
    await change({ parentId: parent!.id });
    await before("company");
    await check(hour + 1, "mine");
    await change({ parentId: null });

    // An independent question on the waiter is personal throughout.
    await db.insert(issueThreadInteractions).values({ id: questionId, companyId, issueId: waitingId, createdByAgentId: agentId, addresseeUserId: userId,
      kind: "ask_user_questions", payload: { version: 1, questions: [{ id: "q", prompt: "Which month?",
        selectionMode: "single", options: [{ id: "jan", label: "January" }] }] } });
    await before("company", 1);
    await check(hour + 1, "mine", 1);
    // Resolving the dependency releases the waiter. Leaving it blocked
    // with no cause would create its own unrelated stalled card.
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, waitingId));
    await change({ status: "done", unblockDescriptor: null });
    await before("closed", 1);
    await check(hour + 1, "closed", 1);
  });
});
