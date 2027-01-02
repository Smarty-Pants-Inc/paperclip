// test-budget:allow-standalone-db: One task, two people and a routed Stop while the agent's lifecycle worker is on another controller.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, budgetIncidents, budgetPolicies, budgetResumeClaims,
  companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { applyAgentBudgetHoldInTransaction, configureAgentLifecycle, createAgentLifecycle, createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { applyAgentPolicyHoldsInTransaction } from "../modules/agent-lifecycle/index.js";
import { budgetService } from "../services/budgets.js";
import { companyService } from "../services/companies.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { heartbeatService } from "../services/heartbeat.js";
import { readCompletedAssistantMessageCandidate, resolveHeartbeatRunResponse } from "../services/heartbeat-run-summary.js";
import { issueService } from "../services/issues.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { issueReferenceService } from "../services/issue-references.js";
import { externalObjectService } from "../services/external-objects.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { admitPersonStop, answerPersonStop, deliverOwnedPersonStops } from "../services/native-runtime/native-person-stop-delivery.js";
import { deliverOwnedPauseTurnStops } from "../services/native-runtime/native-pause-turn-delivery.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { AGENT_LIFECYCLE_STOP_REASON } from "../services/governance-pause-stop.js";
import { deferManualPauseForAcceptedResult } from "../services/pause-turn-before-cancel.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";

describe("a manual Pause during a person's Stop", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    temporary = await startEmbeddedPostgresTestDatabase("pause-after-stop-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function stopped(extra: "queued" | "returned" | "steer" | "both" | "own" | "none" = "none", scenario = "") {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const owner = randomUUID(), member = randomUUID(), boot = randomUUID();
    const second = scenario.startsWith("two members") ? randomUUID() : member;
    const startedAt = new Date(Date.now() - 10_000);
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `P${companyId.slice(0, 6)}` });
    for (const user of new Set([owner, member, second])) {
      await db.insert(authUsers).values({ id: user, name: user, email: `${user}@example.test`, createdAt: startedAt, updatedAt: startedAt });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active",
        membershipRole: user === owner ? "owner" : "member" });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: member });
    const message = async (user: string, offset = 1000) => {
      const id = randomUUID(), at = new Date(startedAt.getTime() + offset);
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: user, body: `Question ${id}`, createdAt: at, updatedAt: at });
      return id;
    };
    const context = (id: string) => ({ issueId, taskId: issueId, commentId: id, wakeCommentId: id, wakeCommentIds: [id], wakeReason: "issue_commented" });
    const asker = extra === "steer" || extra === "own" ? owner : member;
    const opening = await message(asker, -1000);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue",
      status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "automation", responsibleUserId: member,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, contextSnapshot: context(opening) });
    const wake = async (id: string, user: string) => (await db.insert(agentWakeupRequests).values({ companyId, agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: user,
      status: id === opening ? "claimed" : "deferred_issue_execution", runId: id === opening ? runId : null,
      payload: { issueId, commentId: id, mutation: "comment", _paperclipWakeContext: context(id) } }).returning())[0]!;
    const original = await wake(opening, asker);
    await db.update(heartbeatRuns).set({ wakeupRequestId: original.id }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, controllerBootId: boot, controllerGeneration: 1,
      leaseExpiresAt: new Date(Date.now() + 120_000), leaseOwner: "owner", phase: "observed" });
    const event = (seq: number, eventType: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType,
      payload: { prpEvent: { turnId: "turn-1" } } });
    if (scenario === "held") await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, runId));
    else await event(1, "turn.started");
    const mine = extra === "queued" || extra === "returned" ? await message(owner) : null;
    const other = extra !== "none" && extra !== "own" ? await message(second) : null;
    if (extra === "queued") { await wake(mine!, owner); await wake(other!, member); }
    const readRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const third = scenario === "two members interleaved" ? await message(member, 3000) : null;
    if (extra === "steer" || extra === "both") {
      const acknowledge = async (id: string, user: string, offset: number) => {
        const steered = await wake(id, user);
        await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, steered.id));
        return { queueId: steered.id, turnId: "turn-1", status: "acknowledged", acknowledgedAt: new Date(startedAt.getTime() + offset).toISOString() };
      };
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
        [other!]: await acknowledge(other!, second, 2000), ...(third ? { [third]: await acknowledge(third, member, 4000) } : {}),
      } } }).where(eq(heartbeatRuns.id, runId));
    }
    const early = scenario === "explicit before entry"
      ? await issueService(db).addComment(issueId, "Candidates, not a selection:\nBlue\nGreen", { agentId, runId }) : null;
    if (extra === "both") {
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 2, sourceEventId: "other-entered",
        eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${other}`, payload: { kind: "userMessage" } } } });
      if (third) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 3, sourceEventId: "third-entered",
        eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${third}`, payload: { kind: "userMessage" } } } });
      if (scenario === "steer only") await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 3,
        sourceEventId: "only-other", eventType: "item.completed",
        payload: { prpEvent: { turnId: "turn-1", payload: { kind: "agentMessage", channel: "final", answers: [other] } } } });
    }
    if (scenario.startsWith("explicit")) {
      const writer = issueService(db);
      const body = scenario === "explicit marker" ? "Stopped." : scenario === "explicit paragraphs" ? "Result:\n\nBlue." : "The answer is blue.";
      const posted = early ?? await writer.addComment(issueId, body, { agentId, runId });
      const text = early ? "Blue" : scenario === "explicit paragraphs" ? "Result:\nBlue." : posted.body;
      const latest = scenario === "explicit earlier" ? await writer.addComment(issueId, "A later note.", { agentId, runId }) : posted;
      const answers = early || scenario === "explicit names steer" || scenario === "explicit steer only" ? [other!]
        : scenario === "explicit names opening" ? [opening] : scenario === "explicit names both" ? [opening, other!] : undefined;
      const [final] = scenario === "explicit status" ? [] : await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 3,
        eventType: "item.completed", sourceEventId: "final", payload: { prpEvent: { runId, turnId: "turn-1", itemId: "reply", sourceEventId: "final",
          payload: { kind: "agentMessage", channel: "final", text, answers } } } }).returning();
      const { decision } = resolveHeartbeatRunResponse({ resultJson: null, nativeFinalAnswer: true, existingComment: latest,
        runComments: [latest, posted], finalAgentMessage: final && readCompletedAssistantMessageCandidate({ seq: final.seq, prpEvent: final.payload?.prpEvent }) });
      expect(decision).toMatchObject({ chosenSource: "existing_issue_comment", commentId: posted.id, sourceEventId: final?.sourceEventId ?? null });
      if (scenario === "explicit earlier") expect(decision.reasonCodes).toContain("run_comment_holds_final_answer");
      const semanticToolReceipts = scenario === "explicit progress" ? { note: { operationId: "report_progress", result: { commentId: posted.id } } } : {};
      await db.update(heartbeatRuns).set({ resultJson: { ...(await readRun()).resultJson, presentationDecision: decision,
        semanticToolReceipts, ...(scenario === "explicit steer only" ? { continuousReplies: { steer: { questionCommentIds: [other], commentId: posted.id } } } : {})
      } }).where(eq(heartbeatRuns.id, runId));
    }
    if (scenario === "explicit local stop") {
      // The single-controller route confirms the local Stop by clearing pending, without an interrupt.turnId.
      await event(4, "turn.interrupted");
      const personStop = { userId: owner, requestedAt: new Date().toISOString() };
      await db.update(heartbeatRuns).set({ resultJson: { ...(await readRun()).resultJson, personStop } }).where(eq(heartbeatRuns.id, runId));
      return { companyId, agentId, issueId, runId, member, second, owner, opening, mine, other, third, original, readRun, later: undefined, settle: undefined };
    }
    // The delivery pass of the controller that has the turn.
    const deliver = async () => {
      setNativeExecutionActive(runId, true);
      try {
        await deliverOwnedPersonStops(db, [runId], boot, new AbortController().signal);
        return await deliverOwnedPauseTurnStops(db, [runId], boot, new AbortController().signal);
      } finally { setNativeExecutionActive(runId, false); }
    };
    if (scenario === "no stop") return { companyId, agentId, issueId, runId, member, second, owner, opening, mine, other, third, original, readRun, later: undefined,
      settle: async (end: string = "turn.interrupted") => { await event(4, end); await deliver(); } };
    const admitted = await admitPersonStop(db, await readRun(), { userId: owner, pressedAt: new Date().toISOString(), requestId: null });
    if (scenario === "pending" || scenario === "held") {
      expect(admitted.kind).toBe(scenario === "held" ? "hold" : "turn");
      // The rest of this Stop, later: its owner starts the held first turn, and the interrupt lands.
      const settle = async () => {
        if (scenario === "held") { await event(1, "turn.started"); await deliver(); }
        await event(4, "turn.interrupted");
        await deliver();
        if (extra === "returned") await settleProviderReturnedStopInput(db, await readRun(), [mine!, other!]);
      };
      return { companyId, agentId, issueId, runId, member, second, owner, opening, mine, other, third, original, readRun, later: undefined, settle };
    }
    if (admitted.kind !== "turn") throw new Error(`Stop was not admitted: ${admitted.kind}`);
    let later: string | undefined;
    if (scenario.startsWith("joined")) {
      const joined = await admitPersonStop(db, await readRun(), { userId: member, pressedAt: new Date().toISOString(), requestId: null });
      expect(joined).toMatchObject({ kind: "turn", attemptId: admitted.attemptId });
      if (scenario === "joined later") {
        later = (await issueService(db).addComment(issueId, "This is a new question.", { userId: member })).id;
        await wake(later, member);
      }
    }
    // The provider interruption is durable before the owner settles its attempt. The run is still live.
    if (scenario === "explicit then stop item") {
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 4, sourceEventId: "stop-item", eventType: "item.completed",
        payload: { prpEvent: { runId, turnId: "turn-1", itemId: "turn-1:stopped", payload: { kind: "agentMessage", channel: "final", text: "Stopped." } } } });
    }
    await event(scenario === "explicit then stop item" ? 5 : 4, "turn.interrupted");
    await deliver();
    expect(await answerPersonStop(db, companyId, runId, admitted)).toEqual({ turnId: "turn-1" });
    if (scenario === "missed") {
      const missed = await admitPersonStop(db, await readRun(), { userId: member, pressedAt: new Date().toISOString(), requestId: null });
      expect(missed.kind).toBe("no_op");
    }
    if (extra === "returned") await settleProviderReturnedStopInput(db, await readRun(), [mine!, other!]);
    return { companyId, agentId, issueId, runId, member, second, owner, opening, mine, other, third, original, readRun, later, settle: undefined };
  }

  it("a manual Pause alone does not cancel a turn that another live controller runs", async () => {
    const f = await stopped("queued", "no stop");
    await createAgentLifecycle(db).pauseAgent(f.agentId);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const result = await createLifecycleDriver(db, {} as never).runHost(agent as never).catch(error => error);
    const current = await f.readRun();
    expect(current.resultJson?.nativeCancellation).toBeUndefined();
    expect(current.status).toBe("running");
    expect(result).toEqual({ pending: "run_not_terminal" });
  }, 60_000);

  it.each(["asked again", "sent late", "acknowledged", "turn already over", "no answer", "sent, no answer", "unconfirmed", "owner gone", "budget"] as const)(
    "a manual Pause waits for the controller that has the turn, but not forever: %s", async stage => {
      const f = await stopped("none", "no stop");
      if (stage === "owner gone") await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1000) }).where(eq(nativeRunFinalizations.runId, f.runId));
      await createAgentLifecycle(db).pauseAgent(f.agentId);
      const visit = () => deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON);
      const request = async () => (await f.readRun()).resultJson?.pauseTurnRequest;
      const first = await visit();
      expect(first).toBe(stage !== "owner gone");
      if (first) expect(await request()).toMatchObject({ turnId: "turn-1", state: "pending" });
      const saved = await request();
      if (["sent late", "no answer", "sent, no answer", "acknowledged"].includes(stage)) {
        await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{pauseTurnRequest}',
          ${heartbeatRuns.resultJson}->'pauseTurnRequest' || jsonb_build_object('requestedAt', clock_timestamp() - interval '31 seconds')
          || ${JSON.stringify(stage === "no answer" ? {} : { dispatchedAt: new Date().toISOString(),
            ...(stage === "acknowledged" ? { state: "acknowledged" } : {}) })}::jsonb)` }).where(eq(heartbeatRuns.id, f.runId));
      }
      if (stage === "unconfirmed") await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
        '{pauseTurnRequest,state}', '"unconfirmed"')` }).where(eq(heartbeatRuns.id, f.runId));
      if (stage === "budget") await db.transaction(tx => applyAgentBudgetHoldInTransaction(tx as unknown as typeof db, f.companyId, f.agentId, true));
      if (stage === "turn already over") await f.settle!("turn.completed");
      // An ordinary end has time to finish, but a late send buys no extra time.
      expect(await visit()).toBe(["asked again", "turn already over", "acknowledged"].includes(stage));
      if (stage === "asked again") expect(await request()).toEqual(saved);
      const result = (await f.readRun()).resultJson;
      expect(result?.pauseTurnStop).toBeUndefined();
      expect(result?.personStop).toBeUndefined();
    }, 60_000);

  // Nothing has to be interrupted when the turn is over by itself, and its result is still to be saved.
  it.each(["completed", "completed, no result in time", "completed, owner gone", "completed, run being cancelled", "failed"] as const)(
    "a manual Pause after the end of the turn waits for its result, but not forever: %s", async stage => {
      const f = await stopped("none", "no stop");
      await f.settle!(stage === "failed" ? "turn.failed" : "turn.completed");
      if (stage === "completed, owner gone") await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1000) }).where(eq(nativeRunFinalizations.runId, f.runId));
      if (stage === "completed, run being cancelled") await db.update(heartbeatRuns).set({ resultJson: { nativeCancellation: { scope: "run" } } }).where(eq(heartbeatRuns.id, f.runId));
      await createAgentLifecycle(db).pauseAgent(f.agentId);
      const visit = () => deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON);
      const waits = stage === "completed" || stage === "completed, no result in time";
      expect(await visit()).toBe(waits);
      if (waits) expect((await f.readRun()).resultJson?.pauseTurnRequest).toMatchObject({ turnId: null, state: "pending" });
      else expect((await f.readRun()).resultJson?.pauseTurnRequest).toBeUndefined();
      if (stage === "completed, no result in time") {
        await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
          '{pauseTurnRequest,requestedAt}', to_jsonb(clock_timestamp() - interval '31 seconds'))` }).where(eq(heartbeatRuns.id, f.runId));
        expect(await visit()).toBe(false);
      }
    }, 60_000);

  it.each(["ended before the Pause", "ended after it, by itself"])("a manual Pause asks about the next turn when the run goes on, in the time it has: the turn before %s", async order => {
    const f = await stopped("none", "no stop");
    if (order === "ended before the Pause") await f.settle!("turn.completed");
    await createAgentLifecycle(db).pauseAgent(f.agentId);
    const visit = () => deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON);
    const request = async () => (await f.readRun()).resultJson?.pauseTurnRequest as { requestedAt: string };
    expect(await visit()).toBe(true);
    const first = await request();
    if (order !== "ended before the Pause") await f.settle!("turn.completed");
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 5,
      eventType: "turn.started", payload: { prpEvent: { turnId: "turn-2" } } });
    expect(await visit()).toBe(true);
    expect(await request()).toMatchObject({ turnId: "turn-2", state: "pending", requestedAt: first.requestedAt });
  }, 60_000);

  // The real Runner and the lifecycle controller carry these orders through
  // Resume in pause-two-servers. Here check the handoff before any answer.
  it.each([["queued", ""], ["none", ""], ["queued", "then Stop"], ["none", "then Stop"]] as const)(
    "keeps a request distinct from an interruption, %s message waiting, %s", async (extra, then) => {
      const f = await stopped(extra, "no stop");
      await createAgentLifecycle(db).pauseAgent(f.agentId);
      const visit = () => deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON);
      expect(await visit()).toBe(true);
      if (then) {
        expect((await admitPersonStop(db, await f.readRun(), { userId: f.owner, pressedAt: new Date().toISOString(), requestId: null })).kind).toBe("turn");
        await f.settle!();
        expect((await f.readRun()).resultJson?.personStop).toMatchObject({ interrupt: { state: "acknowledged" },
          ...(extra === "queued" ? { returned: [f.mine] } : {}) });
      }
      expect(await visit()).toBe(true);
      expect((await f.readRun()).resultJson?.pauseTurnStop).toBeUndefined();
      expect((await f.readRun()).resultJson?.nativeCancellation).toBeUndefined();
    }, 60_000);

  it("caps lifecycle backoff at the database deadline even after a late first visit", async () => {
    const f = await stopped("none", "no stop");
    await createAgentLifecycle(db).pauseAgent(f.agentId);
    expect(await deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON)).toBe(true);
    await db.update(agents).set({ lifecycleOperation: sql`jsonb_set(${agents.lifecycleOperation}, '{pendingPasses}', '5')` })
      .where(eq(agents.id, f.agentId));
    await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
      '{pauseTurnRequest,requestedAt}', to_jsonb(clock_timestamp() - interval '20 seconds'))` }).where(eq(heartbeatRuns.id, f.runId));
    const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    try {
      await work.process(f.agentId);
      const [next] = await db.select({ until: sql<number>`extract(epoch from (
        (${agents.lifecycleOperation}->>'retryAt')::timestamptz -
        (${heartbeatRuns.resultJson}#>>'{pauseTurnRequest,requestedAt}')::timestamptz))::float8` })
        .from(agents).innerJoin(heartbeatRuns, eq(heartbeatRuns.agentId, agents.id)).where(eq(heartbeatRuns.id, f.runId));
      expect(next!.until).toBeCloseTo(30, 2);
    } finally { await work.stop(); }
  });

  it("does not replace an acknowledged Stop with a run cancellation on a different controller", async () => {
    const f = await stopped();
    await createAgentLifecycle(db).pauseAgent(f.agentId);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const result = await createLifecycleDriver(db, {} as never).runHost(agent as never).catch(error => error);
    const current = await f.readRun();
    expect(current.resultJson?.nativeCancellation).toBeUndefined();
    expect(current.status).toBe("running");
    expect(current.resultJson?.pauseTurnStop).toBeUndefined();
    expect(result).toEqual({ pending: "run_not_terminal" });
    // An old acknowledgement grants no exemption to a different live turn: its controller is asked to end that one too.
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 5,
      eventType: "turn.started", payload: { prpEvent: { turnId: "turn-2" } } });
    expect(await deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON)).toBe(true);
    expect((await f.readRun()).resultJson?.pauseTurnRequest).toMatchObject({ turnId: "turn-2", state: "pending" });
  }, 60_000);

  it.each(["pending", "held", "never settled", "unconfirmed", "budget"] as const)(
    "leaves a Stop its owner has not settled yet to that owner, for a manual Pause and a limited time: %s", async stage => {
      const f = await stopped("none", stage === "held" ? "held" : "pending");
      if (stage === "budget") await db.transaction(tx => applyAgentBudgetHoldInTransaction(tx as unknown as typeof db, f.companyId, f.agentId, true));
      else await createAgentLifecycle(db).pauseAgent(f.agentId);
      if (stage === "never settled") {
        expect(await deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON)).toBe(true);
        await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
          '{pauseTurnRequest,requestedAt}', to_jsonb(clock_timestamp() - interval '31 seconds'))` }).where(eq(heartbeatRuns.id, f.runId));
      }
      if (stage === "unconfirmed") await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
        '{personStopAttempts,0}', ${heartbeatRuns.resultJson}#>'{personStopAttempts,0}' || '{"state":"unconfirmed","fallback":"cancel_run"}'::jsonb)` })
        .where(eq(heartbeatRuns.id, f.runId));
      // False: the caller cancels the whole run, which is how a Stop nobody confirms still ends it.
      expect(await deferManualPauseForAcceptedResult(db, f.runId, AGENT_LIFECYCLE_STOP_REASON)).toBe(stage === "pending" || stage === "held");
      expect((await f.readRun()).resultJson?.pauseTurnStop).toBeUndefined();
    }, 60_000);

  it.each(["opening", "steer", "answered", "receipt", "own", "deleted", "reassigned", "budget", "closed", "archive", "hidden", "stopped marker", "steer only",
    "explicit answer", "explicit earlier", "explicit marker", "explicit progress", "explicit steer only", "joined", "joined later", "missed",
    "explicit names steer", "explicit names opening", "explicit names both", "explicit unnamed", "explicit status", "explicit then stop item",
    "explicit before entry", "explicit paragraphs", "explicit local stop", "two members", "two members interleaved",
    "empty presses", "malformed presses", "bad press time"] as const)(
    "if a manual Pause already cancelled the run, Resume sends only the other person's unanswered input: %s", async scenario => {
      const mixed = scenario.startsWith("two members");
      const bothOwed = mixed || scenario === "explicit unnamed" || scenario === "explicit before entry";
      const both = scenario.endsWith("steer only") || scenario.startsWith("explicit names") || bothOwed;
      const own = ["empty presses", "malformed presses", "bad press time"].includes(scenario);
      const f = await stopped(own ? "own" : scenario === "steer" || scenario === "own" ? scenario : both ? "both" : "none", scenario);
      if (own) {
        const presses = scenario === "empty presses" ? [] : scenario === "malformed presses" ? [{}]
          : [{ ...((await f.readRun()).resultJson!.personStopPresses as object[])[0], pressedAt: "bad" }];
        await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStopPresses}', ${JSON.stringify(presses)}::jsonb)` })
          .where(eq(heartbeatRuns.id, f.runId));
      }
      const lifecycle = createAgentLifecycle(db);
      await lifecycle.pauseAgent(f.agentId);
      const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
      try {
        const [reply] = ["answered", "receipt", "stopped marker", "steer only"].includes(scenario) ? await db.insert(issueComments).values({
          companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: f.runId,
          body: scenario === "stopped marker" ? "Stopped." : "Here is the answer." }).returning() : [];
        // Enter the release hook with the terminal record of a cancellation that beat the turn's end.
        const terminal = { pauseStop: { holds: [scenario === "budget" ? "budget" : scenario === "archive" ? "company_archived" : "manual"], companyPauseReason: null },
          cancellation: { source: "control_plane", initiator: { type: "system" }, expected: true, reason: AGENT_LIFECYCLE_STOP_REASON },
          ...(reply && scenario !== "receipt" ? { presentationDecision: { chosenSource: "final_agent_message", commentId: reply.id, ...(scenario === "steer only" ? { sourceEventId: "only-other" } : {}) } } : {}),
          ...(scenario === "receipt" ? { continuousReplies: { first: { questionCommentIds: [f.opening], commentId: reply!.id } } } : {}) };
        await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date(),
          resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(terminal)}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
        await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, f.original.id));
        await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, f.runId));
        const [environment] = await db.insert(environments).values({ name: `env-${f.runId}`, driver: "sandbox" }).returning();
        const lease = { id: randomUUID(), heartbeatRunId: f.runId, companyId: f.companyId, provider: "sandbox-test", providerLeaseId: randomUUID() };
        await db.insert(environmentLeases).values({ ...lease, environmentId: environment!.id, issueId: f.issueId,
          leasePolicy: "reuse_by_environment", status: "released", releasedAt: new Date(), cleanupStatus: "success",
          metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
        if (scenario === "hidden") await db.update(issues).set({ hiddenAt: new Date() }).where(eq(issues.id, f.issueId));
        if (scenario === "deleted") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.opening));
        if (scenario === "reassigned") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.issueId));
        if (scenario === "closed") await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, f.issueId));
        const release = () => requeueNativePreDispatchInput(db, { companyId: f.companyId, id: f.runId });
        await release();
        await release();
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
        await work.process(f.agentId);
        const state = async () => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.lifecycleState;
        expect(await state()).toBe("paused");
        const owed = bothOwed || ["opening", "steer", "stopped marker", "steer only", "explicit steer only", "explicit marker", "explicit progress",
          "joined later", "missed", "explicit names steer", "explicit names opening", "explicit unnamed", "explicit status"].includes(scenario);
        const expectedIds = f.third ? [f.opening, f.other, f.third] : bothOwed ? [f.opening, f.other]
          : [f.later ?? (scenario === "steer" || scenario === "explicit names opening" ? f.other : f.opening)];
        const saved = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")));
        if (mixed) {
          expect(saved.map(w => w.requestedByActorId).sort()).toEqual([f.member, f.second].sort());
          // Exercise the adverse UUID order, not a fifty-fifty test of two simultaneous receipts.
          for (const w of saved) await db.update(agentWakeupRequests).set({
            id: (w.requestedByActorId === f.member ? "f" : "0") + randomUUID().slice(1),
          }).where(eq(agentWakeupRequests.id, w.id));
        } else expect.soft(saved).toMatchObject(owed ? [{ requestedByActorType: "user", requestedByActorId: f.member,
          payload: { executionWait: { trigger: "pause_lifted" } } }] : []);
        await lifecycle.resumeAgent(f.agentId);
        await work.process(f.agentId);
        expect(await state()).toBe("ready");
        const heartbeat = heartbeatService(db);
        for (let pass = 0; pass < 2; pass++) {
          await release();
          await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        }
        const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
        if (mixed) {
          const claims = await claimWithIdentity(f.companyId, f.agentId, f.issueId);
          expect(claims).toMatchObject([{ ids: expectedIds, active: f.third ? f.member : f.second, message: f.third ?? f.other }]);
        } else expect(next).toMatchObject(owed ? [{ responsibleUserId: f.member,
          contextSnapshot: { wakeCommentIds: expectedIds } }] : []);
      } finally { await work.stop(); }
    });

  it.each(["ordinary task", "reordered chat"])("keeps dispatch order outside Stop handback: %s", async kind => {
    const { companyId, agentId, issueId, member, runId, original } = await stopped();
    const chat = kind === "reordered chat";
    const heartbeat = heartbeatService(db);
    const [issue] = await db.update(issues).set(chat ? { conversationAgentId: agentId,
      conversationUserId: member, conversationState: "active" } : { status: "in_progress" }).where(eq(issues.id, issueId)).returning();
    const ids = [randomUUID(), randomUUID()];
    const start = Date.now() - 5000;
    for (const [index, id] of ids.entries()) {
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: member,
        body: `Input ${index}`, createdAt: new Date(start + index) });
      // The task's ordinary receipts arrived in reverse order. The chat's owner swaps the two slots below.
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "issue_comment", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: member,
        requestedAt: new Date(start + 1000 + (chat ? index : -index)), idempotencyKey: chat ? `conversation-comment:${id}` : null,
        payload: { issueId, commentId: id, _paperclipWakeContext: { issueId, commentId: id, wakeCommentId: id, wakeCommentIds: [id],
          wakeReason: "issue_commented", ...(chat ? { conversationSessionGeneration: issue!.conversationSessionGeneration } : {}) } } });
    }
    if (chat) {
      const references = issueReferenceService(db);
      const queue = createQueuedCommentQueue(db, { syncCommentReferences: references.syncComment,
        deleteCommentReferenceSource: references.deleteCommentSource, syncCommentExternalObjectsSafely: externalObjectService(db).syncCommentSafely });
      const actor = { actorType: "user", actorId: member, agentId: null, agentApiKeyId: null, runId: null } as const;
      const initial = await queue.readBoardQueue({ executor: db, issue: issue!, actor, activeRun: await heartbeat.getRunIssueControl(runId) });
      expect(initial.entries.map(e => e.comment.id)).toEqual(ids);
      const ordered = await queue.reorderQueuedComments({ issue: issue!, actor, queueId: initial.queueId!, revision: initial.revision,
        orderedCommentIds: [...ids].reverse(), now: new Date() });
      expect(ordered.queue.entries.map(e => e.comment.id)).toEqual([...ids].reverse());
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, original.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    const expected: string[] = [ids[1]!];
    if (chat) await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    else {
      // A fresh task wake adopts both waiting receipts in dispatch order, then its own comment.
      const { id } = await issueService(db).addComment(issueId, "Follow-up", { userId: member });
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId, commentId: id }, requestedByActorType: "user", requestedByActorId: member,
        contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
      expected.push(ids[0]!, id);
    }
    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} <> ${runId}`));
    expect(next.map(run => queuedCommentIdsFromRunContext(run.contextSnapshot))).toEqual([expected]);
  });

  // At the first committed claim, use the executor's identity writer with the claimed
  // message order, then stop before starting a provider. Check the persisted active revision.
  async function claimWithIdentity(companyId: string, agentId: string, issueId: string, beforeClaim?: () => Promise<void>) {
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
    registerRunStartHandover(starts);
    const claims: unknown[] = [];
    const heartbeat = heartbeatService(db);
    const worker = heartbeatService(db, {
      beforeChatControlRecoveryCheck: async ({ stage }) => { if (stage === "claim") await beforeClaim?.(); },
      beforeRunAttempt: async runId => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const ids = queuedCommentIdsFromRunContext(run!.contextSnapshot);
      const identity = await initializeRunIdentity(db, { companyId, issueId, runId, messageIds: ids,
        responsibleUserId: run!.responsibleUserId, cause: "issue_commented" });
      const [active] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
        eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.activeIdentityContextId, identity.id)));
      claims.push({ run, ids, active: active?.responsibleUserId, message: identity.messageId });
      await heartbeat.cancelRun(runId, "End the test at executor entry", { resultJson: {
        cancelledByActorType: "user", cancelledByUserId: identity.responsibleUserId,
      } });
    } });
    try {
      await starts.ready;
      await starts.begin();
      expect(starts.isReady()).toBe(true);
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      return claims;
    } finally {
      closeProcessRunAdmission();
      await starts.stop();
      registerRunStartHandover(null);
      await coordinator.stop();
    }
  }

  it.each(["cancelled", "done"] as const)("a fresh comment on a %s task respects cancellation until Resume", async status => {
    const { agentId, companyId, member, runId } = await stopped();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const [issue] = await db.insert(issues).values({ companyId, title: "Reopen", status,
      assigneeAgentId: agentId, responsibleUserId: member, [status === "cancelled" ? "cancelledAt" : "completedAt"]: new Date() }).returning();
    const issueId = issue!.id;
    const { id } = await issueService(db).addComment(issueId, "A new question after the task closed.", { userId: member });
    const wake = () => heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_reopened_via_comment",
      payload: { issueId, commentId: id }, requestedByActorType: "user", requestedByActorId: member,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_reopened_via_comment",
        commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
    await wake();
    if (status === "cancelled") {
      expect(await claimWithIdentity(companyId, agentId, issueId)).toEqual([]);
      // A note alone cannot undo cancellation. An explicit Resume reopens before sending the wake.
      await db.update(issues).set({ status: "todo", cancelledAt: null }).where(eq(issues.id, issueId));
      await wake();
    }
    expect(await claimWithIdentity(companyId, agentId, issueId)).toMatchObject([{ active: member, ids: [id], message: id }]);
  });

  it("a comment from before the cancel starts no run on the cancelled task, a comment after it does", async () => {
    const { agentId, companyId, member, runId } = await stopped();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const [issue] = await db.insert(issues).values({ companyId, title: "Waits for the agent", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: member }).returning();
    const issueId = issue!.id;
    const say = async (body: string) => {
      const { id } = await issueService(db).addComment(issueId, body, { userId: member });
      await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId, commentId: id }, requestedByActorType: "user", requestedByActorId: member,
        contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
      return id;
    };
    await say("Please also check the second page.");
    await issueService(db).update(issueId, { status: "cancelled" });
    expect(await claimWithIdentity(companyId, agentId, issueId)).toEqual([]);
    expect(await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))
      .toMatchObject([{ status: "cancelled", startedAt: null, errorCode: "issue_terminal_status" }]);
    // A note alone does not undo the cancel: the person opens the task again and then writes.
    await issueService(db).update(issueId, { status: "todo" });
    const id = await say("Please answer this after all.");
    expect(await claimWithIdentity(companyId, agentId, issueId)).toMatchObject([{ active: member, ids: [id], message: id }]);
  });

  async function stopAndRaiseBudget(companyId: string, agentId: string, runId: string, owner: string,
    work: ReturnType<typeof configureAgentLifecycle>) {
    const scope = { companyId, scopeType: "agent" as const, scopeId: agentId, windowKind: "calendar_month_utc" as const };
    const [policy] = await db.insert(budgetPolicies).values({ ...scope, amount: 1, hardStopEnabled: true, isActive: true }).returning();
    const [incident] = await db.insert(budgetIncidents).values({ ...scope, policyId: policy!.id, metric: "billed_cents",
      windowStart: new Date(Date.now() - 86_400_000), windowEnd: new Date(Date.now() + 86_400_000),
      thresholdType: "hard", amountLimit: 1, amountObserved: 0, createdAt: new Date(Date.now() - 1000) }).returning();
    await db.transaction(tx => applyAgentBudgetHoldInTransaction(tx as unknown as typeof db, companyId, agentId, true));
    await work.process(agentId);
    const [cancelled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(cancelled?.status).toBe("cancelled");
    expect.soft(cancelled?.resultJson?.pauseStop).toMatchObject({ holds: ["budget"] });
    await budgetService(db).resolveIncident(companyId, incident!.id, { action: "raise_budget_and_resume", amount: 500 }, owner, "local_implicit");
    const claims = await db.select().from(budgetResumeClaims).where(eq(budgetResumeClaims.runId, runId));
    expect(claims).toMatchObject([{ runId, incidentId: incident!.id }]);
  }

  it.each([["returned", "route"], ["returned", "worker"], ["queued", "route"], ["queued", "worker"], ["queued", "unrelated"],
    ["queued", "budget alone"], ["queued", "budget after Resume"], ["queued", "task cancelled"],
    ["queued", "pause after prefetch"], ["returned", "task cancelled"], ["queued", "task done"],
    ["queued", "company then task cancelled"], ["queued", "company then budget after Resume"]] as const)(
    "checks the promoted member's %s message and session with admission closed: %s", async (extra, first) => {
    const f = await stopped(extra);
    const heartbeat = heartbeatService(db);
    const session = randomUUID();
    await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, lastRunId: f.runId, sessionDisplayId: session, sessionParamsJson: { sessionId: session } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), sessionIdAfter: session }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, f.runId));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, f.original.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
    const queued = await successors();
    expect(queued).toMatchObject([{ status: "queued", startedAt: null, sessionIdBefore: session,
      responsibleUserId: f.member, contextSnapshot: { wakeCommentIds: [f.other] } }]);
    const wake = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queued[0]!.wakeupRequestId!)))[0]!;
    expect(await wake()).toMatchObject({ status: "queued", reason: "issue_execution_promoted", requestedByActorId: f.member });
    const lifecycle = createAgentLifecycle(db);
    const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    const state = async () => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.lifecycleState;
    try {
      if (first.startsWith("company then")) {
        for (const status of ["paused", "active"] as const) {
          await companyService(db).update(f.companyId, { status });
          // Project this company's hold directly; a global sweep can select a different company.
          await db.transaction(tx => applyAgentPolicyHoldsInTransaction(tx as unknown as typeof db, createAgentLifecycleEffects(),
            f.companyId, f.agentId, { companyStatus: status }));
          await work.process(f.agentId);
          expect(await state()).toBe(status === "paused" ? "paused" : "ready");
          expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "queued", startedAt: null,
            resultJson: { pauseStop: { holds: ["company_paused"], companyPauseReason: null } } }]);
        }
      }
      if (first === "budget alone") return await stopAndRaiseBudget(f.companyId, f.agentId, queued[0]!.id, f.owner, work);
      if (first === "unrelated") {
        // Break the predecessor link before Pause can start either cancellation sweep.
        await db.update(agentWakeupRequests).set({ payload: { ...(await wake()).payload, promotedAfterPersonStopRunId: randomUUID() } })
          .where(eq(agentWakeupRequests.id, queued[0]!.wakeupRequestId!));
      }
      if (first === "pause after prefetch") {
        let paused = false;
        const raced = await claimWithIdentity(f.companyId, f.agentId, f.issueId, async () => {
          if (paused) return;
          // Both sweeps finish after the dispatcher read a ready agent but before it takes the claim lock.
          await lifecycle.pauseAgent(f.agentId);
          await heartbeat.cancelActiveForAgent(f.agentId);
          await work.process(f.agentId);
          paused = true;
        });
        expect(paused).toBe(true);
        expect(await state()).toBe("paused");
        expect(raced).toEqual([]);
        expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "queued", startedAt: null }]);
        expect(await wake()).toMatchObject({ status: "queued", runId: queued[0]!.id });
      } else await lifecycle.pauseAgent(f.agentId);
      if (first === "route" || first === "unrelated") await heartbeat.cancelActiveForAgent(f.agentId);
      // The worker can win the run cancellation and still be settling its wake when the route returns.
      await work.process(f.agentId);
      expect(await state()).toBe("paused");
      if (first === "unrelated") {
        expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "cancelled", startedAt: null }]);
        expect((await wake()).status).toBe("cancelled");
        return;
      }
      if (first === "worker") await heartbeat.cancelActiveForAgent(f.agentId);
      expect(await wake()).toMatchObject({ status: "queued", runId: queued[0]!.id });
      expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "queued", startedAt: null }]);
      const closed = first.endsWith("task cancelled") ? "cancelled" : first === "task done" ? "done" : null;
      if (closed) await issueService(db).updateForCompany(f.issueId, f.companyId, { status: closed });
      await lifecycle.resumeAgent(f.agentId);
      await work.process(f.agentId);
      expect(await state()).toBe("ready");
      if (closed) {
        expect(await claimWithIdentity(f.companyId, f.agentId, f.issueId)).toEqual([]);
        expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "cancelled", startedAt: null }]);
        expect(await wake()).toMatchObject({ status: "cancelled" });
        const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
        expect(task).toMatchObject({ status: closed, executionRunId: null });
        return;
      }
      expect(await successors()).toMatchObject([{ id: queued[0]!.id, status: "queued", sessionIdBefore: session,
        responsibleUserId: f.member, contextSnapshot: { wakeCommentIds: [f.other] } }]);
      if (first.endsWith("budget after Resume")) return await stopAndRaiseBudget(f.companyId, f.agentId, queued[0]!.id, f.owner, work);
      const claims = await claimWithIdentity(f.companyId, f.agentId, f.issueId);
      expect(claims).toMatchObject([{ active: f.member, message: f.other, run: {
        id: queued[0]!.id, status: "running", startedAt: expect.any(Date), responsibleUserId: f.member,
        sessionIdBefore: session, contextSnapshot: { wakeCommentIds: [f.other] },
      } }]);
    } finally { await work.stop(); }
  });

  it.each([["queued", "acknowledged"], ["returned", "acknowledged"], ["queued", "pending"], ["returned", "pending"], ["queued", "held"]] as const)(
    "sends the other person's %s follow-up once after Resume, with the Stop %s when the Pause comes", async (extra, stage) => {
    const f = await stopped(extra, stage === "acknowledged" ? "" : stage);
    const lifecycle = createAgentLifecycle(db);
    await lifecycle.pauseAgent(f.agentId);
    const driver = createLifecycleDriver(db, {} as never);
    const work = configureAgentLifecycle(db, driver);
    try {
      const current = async () => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
      const heartbeat = heartbeatService(db);
      if (f.settle) {
        // The Pause's worker is on another controller and comes first. The Stop's owner then ends the turn.
        const paused = await driver.runHost(await current() as never).catch(error => error);
        const run = await f.readRun();
        expect(run.resultJson?.nativeCancellation).toBeUndefined();
        expect(run.status).toBe("running");
        expect(paused).toEqual({ pending: "run_not_terminal" });
        await f.settle();
        expect((await f.readRun()).resultJson?.personStopAttempts).toMatchObject([{ state: "acknowledged" }]);
      }
      expect((await f.readRun()).resultJson?.personStop).toMatchObject({ returned: [f.mine] });
      // Provider terminal and release: the earlier, already answered opening stays with this run.
      const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: f.runId, body: "The opening is answered." }).returning();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
        resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id } })}::jsonb` })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, f.runId));
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, f.original.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
      await work.process(f.agentId);
      expect((await current()).lifecycleState).toBe("paused");
      const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
      expect(await successors()).toHaveLength(0);
      await lifecycle.resumeAgent(f.agentId);
      await work.process(f.agentId);
      expect((await current()).lifecycleState).toBe("ready");
      for (let pass = 0; pass < 2; pass++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      expect(await successors()).toMatchObject([{ responsibleUserId: f.member, contextSnapshot: { wakeCommentIds: [f.other] } }]);
    } finally { await work.stop(); }
  });
});
