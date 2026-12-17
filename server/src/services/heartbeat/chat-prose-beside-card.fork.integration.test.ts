import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as usageReceipts from "../usage-receipts.js";
import { issueService } from "../issues.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "./run-completion.js";

vi.mock("../live-events.js", () => ({ publishLiveEvent: vi.fn() }));

// The LIVE completion path (completeRun) for a person's chat whose run made its own question card and ended yielded with its final prose: the prose is the reply when the deployment
// setting is on, the card stays the action, and with the setting off the response stays with the card. Same fixture shape as the run-completion boundary tests, kept in this fork file.
type Dependencies = HeartbeatRunCompletionDependencies;
function callbacks(db: Db) {
  const state = createHeartbeatRunState(db);
  const lifecycleDeps = {
    ...state, ...createHeartbeatRunPreparation(db),
    issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() }, recovery: { escalateStrandedAssignedIssue: vi.fn() }, companySkills: { completeTestRunForIssue: vi.fn() },
    budgets: { getInvocationBlock: vi.fn(async () => null) }, treeControlSvc: { getActivePauseHoldGate: vi.fn(async () => null) }, enqueueWakeup: vi.fn(),
    getCurrentUserRedactionOptions: vi.fn<HeartbeatLifecycleDependencies["getCurrentUserRedactionOptions"]>(async () => ({ enabled: false })),
    getAgentInvokability: vi.fn<HeartbeatLifecycleDependencies["getAgentInvokability"]>(async () => ({ invokable: true })),
    emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {},
  } satisfies HeartbeatLifecycleDependencies;
  const lifecycle = createHeartbeatLifecycle(db, lifecycleDeps);
  return {
    ...state, ...lifecycle,
    setRunStatusIfRunning: vi.fn(lifecycle.setRunStatusIfRunning), setWakeupStatus: vi.fn(lifecycle.setWakeupStatus),
    upsertTaskSession: vi.fn(state.upsertTaskSession), clearTaskSessions: vi.fn(state.clearTaskSessions),
    classifyAndPersistRunLiveness: vi.fn<Dependencies["classifyAndPersistRunLiveness"]>(async run => run),
    completeSkillTestRunForHeartbeatOutcome: vi.fn<Dependencies["completeSkillTestRunForHeartbeatOutcome"]>(async () => null),
    refreshContinuationSummaryForRun: vi.fn<Dependencies["refreshContinuationSummaryForRun"]>(async () => null),
    findRunIssueComment: vi.fn<Dependencies["findRunIssueComment"]>(async () => null),
    findLatestCompletedFinalAgentMessage: vi.fn<Dependencies["findLatestCompletedFinalAgentMessage"]>(async () => null),
    finalizeIssueCommentPolicy: vi.fn<Dependencies["finalizeIssueCommentPolicy"]>(async () => ({ outcome: "not_applicable", queuedRun: null })),
    handleIssueReviewPathDisposition: vi.fn<Dependencies["handleIssueReviewPathDisposition"]>(async () => undefined),
    handleRunLivenessContinuation: vi.fn<Dependencies["handleRunLivenessContinuation"]>(),
    handleSuccessfulRunHandoff: vi.fn<Dependencies["handleSuccessfulRunHandoff"]>(),
    updateRuntimeState: vi.fn<Dependencies["updateRuntimeState"]>(), scheduleBoundedRetryForRun: vi.fn<Dependencies["scheduleBoundedRetryForRun"]>(),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: vi.fn<Dependencies["scheduleInteractionContinuationInfrastructureRetryIfEligible"]>(async () => null),
    timerClaimWasFirstHeartbeat: vi.fn<Dependencies["timerClaimWasFirstHeartbeat"]>(() => undefined),
    releaseIssueExecutionAndPromote: vi.fn<Dependencies["releaseIssueExecutionAndPromote"]>(async () => undefined),
    finalizeAgentStatus: vi.fn<Dependencies["finalizeAgentStatus"]>(async () => undefined),
    enqueueWakeup: vi.fn<Dependencies["enqueueWakeup"]>(),
    issuesSvc: { addComment: vi.fn<Dependencies["issuesSvc"]["addComment"]>() },
    recovery: { reconcileLegacyContinuation: vi.fn<Dependencies["recovery"]["reconcileLegacyContinuation"]>(), reconcileResolvedDependencyWakeBackstop: vi.fn<Dependencies["recovery"]["reconcileResolvedDependencyWakeBackstop"]>() },
    getCurrentUserRedactionOptions: lifecycleDeps.getCurrentUserRedactionOptions, budgetHooks: {},
    runLogStore: { finalize: vi.fn<Dependencies["runLogStore"]["finalize"]>(async () => ({ bytes: 123, sha256: "log-hash", compressed: true })) },
    traceStore: { finalize: vi.fn<Dependencies["traceStore"]["finalize"]>() },
    processRunCancellationSettlements: new Map<string, { settled: Promise<void>; failed: boolean }>(),
    failedProcessRunCancellations: new Map<string, { settled: Promise<void>; failed: boolean }>(),
  } satisfies Dependencies;
}

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a person's chat on the live completion path: final prose beside the run's own card", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    vi.spyOn(usageReceipts, "indexPendingUsageReceipts").mockResolvedValue(new Map());
    vi.spyOn(usageReceipts, "recoverPendingRunUsageReceipts").mockResolvedValue([]);
    database = await startEmbeddedPostgresTestDatabase("chat-prose-beside-card-live-");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.restoreAllMocks(); });
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  afterEach(() => { vi.unstubAllEnvs(); });

  const answer = "I checked both projects. The billing one owns this; the card asks you to confirm the move.";

  async function liveRun(input: { setting: boolean; ownCard: boolean; withProse?: boolean; commentary?: string; delivery?: boolean }) {
    const [company] = await db.insert(companies).values({ name: "Completion", issuePrefix: `CPB${randomUUID().slice(0, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Chat agent", adapterType: "paperclip_runner" }).returning();
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", input.setting ? "1" : "");
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company!.id, agentId: agent!.id, source: "on_demand", status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, wakeupRequestId: wake!.id, status: "running", runtimeMode: "native" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id, responsibleUserId: "local-board",
      conversationAgentId: agent!.id, conversationUserId: "local-board", conversationState: "active" }).returning();
    await db.update(heartbeatRuns).set({ nativeIssueId: issue!.id, responsibleUserId: "local-board",
      contextSnapshot: { issueId: issue!.id, conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, run!.id));
    if (input.ownCard) {
      await issueThreadInteractionService(db).create(issue!, { kind: "ask_user_questions", sourceRunId: run!.id, continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "model", prompt: "Which model?", selectionMode: "single", required: true, options: [{ id: "flash", label: "Flash" }] }] } },
        { agentId: agent!.id, runId: run!.id });
    }
    let deliveryId: string | null = null;
    if (input.delivery) {
      await db.insert(authUsers).values({ id: "local-board", name: "Person", email: "local-board@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      // A finished task's completion report is queued for this run to tell the person.
      const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Task", status: "done", completedAt: new Date(Date.now() - 120_000) }).returning();
      await db.insert(chatTaskHandoffs).values({ taskId: task!.id, companyId: company!.id, conversationId: issue!.id, agentId: agent!.id, sessionGeneration: 0 });
      const [queued] = await db.insert(chatCompletionDeliveries).values({ companyId: company!.id, taskId: task!.id, statusVersion: 1, status: "queued", targetRunId: run!.id }).returning();
      deliveryId = queued!.id;
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue!.id, conversationSessionGeneration: 0, chatCompletionDeliveryIds: [deliveryId] } }).where(eq(heartbeatRuns.id, run!.id));
    }
    if (input.commentary !== undefined) {
      // What a real Pi chat turn records when it is parked at its own card: the person's message, commentary prose, the card's tool call, and no final item.
      const turnId = randomUUID(), sessionId = randomUUID();
      const record = (seq: number, eventType: string, itemId: string | null, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId: company!.id, runId: run!.id,
        agentId: agent!.id, seq, eventType, stream: "system", level: "info", sourceEventId: `${run!.id}:${seq}`, protocolSchemaVersion: 1,
        payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId: run!.id, sourceEventId: `${run!.id}:${seq}`, ...(itemId ? { itemId } : {}), ...(itemId ? { payload } : {}) } } });
      await record(1, "turn.started", null, {});
      await record(2, "item.completed", `${turnId}:input:first`, { kind: "userMessage", text: "Which model?" });
      await record(3, "item.completed", `${turnId}:m1:b1`, { kind: "agentMessage", channel: "progress", providerPhase: "commentary", text: input.commentary });
      await record(4, "item.completed", `${turnId}:tool:card`, { kind: "dynamicToolCall", text: "" });
      await db.update(heartbeatRuns).set({ nextEventSeq: 5 }).where(eq(heartbeatRuns.id, run!.id));
    }
    const deps = callbacks(db);
    const controller = new AbortController();
    const [fresh] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    const completeInput: CompleteHeartbeatRunInput = {
      run: fresh!, agent: agent!, issueId: issue!.id, issueRef: issue!, signal: controller.signal,
      output: { handle: { store: "local_file", logRef: "test-log" }, outputProgressState: { pending: { bytes: 7 } }, flushOutputProgress: vi.fn(async () => {}), stdoutExcerpt: "answer", stderrExcerpt: "" } as never,
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: "completion-task", configuredModel: "test-model",
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType, effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null } as never) },
      readFailureReportSecrets: () => [], onLog: async () => {},
      adapterResult: { exitCode: 0, signal: null, timedOut: false, sessionId: "provider-session", sessionParams: { sessionId: "provider-session" }, usage: { inputTokens: 20, cachedInputTokens: 5, outputTokens: 10 } },
      sessionCodec: getAdapterSessionCodec(agent!.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null }, configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {},
    } as never;
    completeInput.issueContext = await createHeartbeatRunPreparation(db).getIssueExecutionContext(company!.id, issue!.id);
    completeInput.adapterResult.resultJson = { nativeResult: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Waiting for the answer.",
      continuation: { kind: "response_wake", summary: "Wait for the answer.", idempotencyKey: "own-card-wait" } },
      finalizationPhase: "committed", finalizationReasonCode: "governed_response_waiting" };
    if (input.withProse !== false) deps.findLatestCompletedFinalAgentMessage.mockResolvedValue({ seq: 1, text: answer, sourceEventId: "final-event", channel: "final",
      reasonCode: "latest_non_empty_completed_final_agent_message" });
    // With a queued completion report the real comment service runs (it is what would mark the report delivered).
    if (input.delivery) deps.issuesSvc.addComment.mockImplementation((...args) => issueService(db).addComment(...args));
    else deps.issuesSvc.addComment.mockImplementation(async (issueId, body) => {
      const [comment] = await db.insert(issueComments).values({ companyId: company!.id, issueId, authorAgentId: agent!.id, authorType: "agent", createdByRunId: run!.id, body }).returning();
      return { ...comment!, authorType: "agent" as const };
    });
    await createHeartbeatRunCompletion(db, deps).completeRun(completeInput);
    const posted = (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issue!.id), eq(issueComments.createdByRunId, run!.id)))).map(comment => comment.body);
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    const [after] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    // The card-wait line (a fixed system notice, not one of the run's comments): whether the chat holds it.
    const notices = (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issue!.id), eq(issueComments.authorType, "system")))).map(comment => comment.body);
    return { deliveryStatus: deliveryId ? (await db.select({ status: chatCompletionDeliveries.status }).from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, deliveryId)))[0]?.status : undefined, notices, posted, decision: (saved!.resultJson as Record<string, unknown> | null)?.presentationDecision as Record<string, unknown> | undefined, state: after!.conversationState };
  }

  it("a chat's own pending card does not take the final prose: it is the reply, once, and the chat waits", async () => {
    const settled = await liveRun({ setting: true, ownCard: true });
    process.stdout.write(`LIVE pi + own card: posted=${JSON.stringify(settled.posted)} decision=${JSON.stringify(settled.decision)} state=${settled.state}\n`);
    expect(settled.posted).toEqual([answer]);
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "create" });
    expect(settled.state).toBe("waiting");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("a turn parked at its own card, with commentary prose and no final, posts that prose once beside the card", async () => {
    const settled = await liveRun({ setting: true, ownCard: true, withProse: false, commentary: answer });
    process.stdout.write(`LIVE pi parked, commentary: posted=${JSON.stringify(settled.posted)} decision=${JSON.stringify(settled.decision)} state=${settled.state}\n`);
    expect(settled.posted).toEqual([answer]);
    // Settled, owing no comment: a "create" with no comment would keep the presentation drain (and so the agent's sleep) waiting for ever.
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "none", commentId: null });
    expect(settled.state).toBe("waiting");
    // The prose is the run's reply, so the fixed card-wait line stays silent beside it.
    expect(settled.notices).toEqual([]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("the prose beside the card is no completion report: a queued completion report for the run stays queued", async () => {
    const settled = await liveRun({ setting: true, ownCard: true, withProse: false, commentary: answer, delivery: true });
    expect(settled.posted).toEqual([answer]);
    expect(settled.decision).toMatchObject({ commentId: null });
    expect(settled.deliveryStatus).toBe("queued");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("a parked turn whose model wrote no prose still gets the fixed card-wait line", async () => {
    const settled = await liveRun({ setting: true, ownCard: true, withProse: false, commentary: "" });
    expect(settled.posted).toEqual([]);
    expect(settled.notices).toHaveLength(1);
    expect(settled.notices[0]).toContain("Waiting for you:");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("with the setting off a parked turn's commentary is not posted", async () => {
    const settled = await liveRun({ setting: false, ownCard: true, withProse: false, commentary: answer });
    expect(settled.posted).toEqual([]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("a card-only answer with no prose posts nothing, and the chat waits on the card", async () => {
    const settled = await liveRun({ setting: true, ownCard: true, withProse: false });
    expect(settled.posted).toEqual([]);
    expect(settled.state).toBe("waiting");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("with the setting off the existing rule holds: its own card owns the response", async () => {
    const settled = await liveRun({ setting: false, ownCard: true });
    expect(settled.posted).toEqual([]);
    expect(settled.decision).toMatchObject({ chosenSource: "none", commentAction: "none" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
