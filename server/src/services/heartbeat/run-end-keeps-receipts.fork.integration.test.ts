// test-budget:allow-standalone-db: fork-only case for what a run's end keeps of the replies that were saved while it ended.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { unansweredHandedInputs } from "../conversation-owed-input.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import * as usageReceipts from "../usage-receipts.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "./run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";

// The agent puts a question up, goes on, and answers twice in the same turn; a person's two messages went into it. Each reply is saved with a receipt
// that names the messages it answers. The run's end reads the run, builds its result from that copy and stores it later: what was saved in between stays.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the receipts of a turn's replies, saved while its run ends", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  beforeAll(async () => {
    vi.spyOn(usageReceipts, "indexPendingUsageReceipts").mockResolvedValue(new Map());
    vi.spyOn(usageReceipts, "recoverPendingRunUsageReceipts").mockResolvedValue([]);
    database = await startEmbeddedPostgresTestDatabase("run-end-receipts-");
    db = createDb(database.connectionString) as unknown as Db;
  }, 120_000);
  afterAll(async () => { await (db as unknown as ReturnType<typeof createDb>)?.$client.end(); await database?.cleanup(); vi.restoreAllMocks(); });

  it("stay on the run, so that each message counts as answered once", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), turnId = "turn-1", userId = "person", began = Date.now() - 300_000;
    const at = (seconds: number) => new Date(began + seconds * 1_000);
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `G${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning();
    const issueId = issue!.id, said: string[] = [], acks: Record<string, unknown> = {};
    for (const [index, body] of ["Where do the beans go?", "And the peas?", "And the leeks?"].entries()) {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body, createdAt: at(index * 10), updatedAt: at(index * 10) }).returning();
      said.push(message!.id);
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
        requestedAt: at(index * 10), idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId, commentId: message!.id } }).returning();
      if (index) acks[message!.id] = { status: "acknowledged", queueId: wake!.id, turnId, acknowledgedAt: at(index * 10 + 1).toISOString(), afterEventSeq: index * 10 };
    }
    const [first, second, third] = said as [string, string, string];
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: sessionId,
      responsibleUserId: userId, createdAt: at(1), startedAt: at(1), nextEventSeq: 100, resultJson: { queuedSteeringAcknowledgements: acks },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: first, wakeCommentIds: [first], conversationSessionGeneration: issue!.conversationSessionGeneration } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed" });
    const event = (seq: number, eventType: string, itemId: string, payload: Record<string, unknown>) => ({ companyId, runId, agentId, seq, eventType, sourceEventId: `${runId}:${seq}`,
      payload: { prpEvent: { turnId, itemId, payload } } });
    await db.insert(heartbeatRunEvents).values([event(1, "turn.started", "", {}), event(2, "item.started", `${turnId}:input:opening`, { kind: "userMessage" }),
      event(11, "item.started", `${turnId}:input:${second}`, { kind: "userMessage" }), event(12, "item.completed", `${turnId}:1`, { kind: "agentMessage", channel: "final", answers: [second] }),
      event(21, "item.started", `${turnId}:input:${third}`, { kind: "userMessage" }), event(22, "item.completed", `${turnId}:2`, { kind: "agentMessage", channel: "final", answers: [third] })]);
    const replies = await db.insert(issueComments).values(["Beans north, peas south.", "Leeks in the shade."].map((body, index) => ({ companyId, issueId, authorType: "agent" as const,
      authorAgentId: agentId, createdByRunId: runId, body, createdAt: at(15 + index * 10) }))).returning();
    const receipts = { continuousReplies: { one: { commentId: replies[0]!.id, questionCommentIds: [first, second], sourceEventId: `${runId}:12` },
      two: { commentId: replies[1]!.id, questionCommentIds: [third], sourceEventId: `${runId}:22` } } };

    const state = createHeartbeatRunState(db), stub = vi.fn(async () => null);
    const lifecycle = createHeartbeatLifecycle(db, { ...state, ...createHeartbeatRunPreparation(db), issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() },
      recovery: { escalateStrandedAssignedIssue: vi.fn() }, companySkills: { completeTestRunForIssue: vi.fn() }, budgets: { getInvocationBlock: stub },
      treeControlSvc: { getActivePauseHoldGate: stub }, enqueueWakeup: vi.fn(), getCurrentUserRedactionOptions: async () => ({ enabled: false }),
      getAgentInvokability: async () => ({ invokable: true }), emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {} } as unknown as HeartbeatLifecycleDependencies);
    const completion = createHeartbeatRunCompletion(db, { ...state, ...lifecycle,
      // The server that settles the turn is first: it saves the replies with their receipts, and closes the run.
      setRunStatusIfRunning: (async (...args: Parameters<typeof lifecycle.setRunStatusIfRunning>) => {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(receipts)}::jsonb` }).where(eq(heartbeatRuns.id, runId));
        return lifecycle.setRunStatusIfRunning(...args);
      }), classifyAndPersistRunLiveness: async (row: unknown) => row, completeSkillTestRunForHeartbeatOutcome: stub, refreshContinuationSummaryForRun: stub, findRunIssueComment: stub,
      findLatestCompletedFinalAgentMessage: stub, finalizeIssueCommentPolicy: async () => ({ outcome: "not_applicable", queuedRun: null }), handleIssueReviewPathDisposition: stub,
      handleRunLivenessContinuation: stub, handleSuccessfulRunHandoff: stub, updateRuntimeState: stub, scheduleBoundedRetryForRun: stub, scheduleInteractionContinuationInfrastructureRetryIfEligible: stub,
      timerClaimWasFirstHeartbeat: () => undefined, releaseIssueExecutionAndPromote: stub, finalizeAgentStatus: stub, enqueueWakeup: stub, issuesSvc: { addComment: vi.fn() },
      recovery: { reconcileLegacyContinuation: stub, reconcileResolvedDependencyWakeBackstop: stub }, getCurrentUserRedactionOptions: async () => ({ enabled: false }), budgetHooks: {},
      runLogStore: { finalize: async () => ({ bytes: 1, sha256: "log", compressed: true }) }, traceStore: { finalize: stub }, processRunCancellationSettlements: new Map(),
      failedProcessRunCancellations: new Map() } as unknown as HeartbeatRunCompletionDependencies);
    await completion.completeRun({ run: run!, agent: agent!, issueId, issueRef: null, signal: new AbortController().signal,
      output: { handle: { store: "local_file", logRef: "log" }, outputProgressState: { pending: { bytes: 0 } }, flushOutputProgress: async () => {}, stdoutExcerpt: "", stderrExcerpt: "" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: issueId, configuredModel: "test-model",
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType, effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null,
          environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false, sessionId, sessionDisplayId: "provider", usage: { inputTokens: 1, cachedInputTokens: 0, outputTokens: 1 }, usageBasis: "per_run", costUsd: 0,
        provider: "test", model: "test-model", resultJson: { finalResponse: "Leeks in the shade." }, nativeFinalization: { schema: "paperclip.native-finalization.v1", runtimeMode: "native", runId, companyId, issueId,
          result: {}, terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" }, turnId, sourceInstanceId: "test",
          normalizedSessionId: sessionId, providerSessionId: "provider", driverKind: "test", driverVersion: "1", nativeEventCount: 6, highestContiguousSourceSeq: 6, workspaceFinalizeStatus: "succeeded" } },
      sessionCodec: getAdapterSessionCodec(agent!.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null }, configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {},
      currentUserRedactionOptions: { enabled: false }, providerTraceCapture: true, onProviderTraceFinalized: () => {}, issueContext: null, onLog: async () => {} } as unknown as CompleteHeartbeatRunInput);

    const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(ended).toMatchObject({ status: "succeeded", resultJson: { finalResponse: "Leeks in the shade.", queuedSteeringAcknowledgements: acks, ...receipts } });
    expect(await unansweredHandedInputs(db, companyId, issueId, said)).toEqual([]);
    expect(await releaseUncoveredSteeredWakes(db, { companyId, runId }), "nothing goes to the agent again").toEqual([]);
  }, 60_000);
});
