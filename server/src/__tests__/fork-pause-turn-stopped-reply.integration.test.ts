// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream completion suites so upstream syncs merge cleanly
// A Board Pause of a live Pi turn interrupts it the way a person's Stop does: Pi answers with its own
// "<turnId>:stopped" message, "Stopped.", and completes the turn. Run completion must record that marker
// as the Stop notice it is, not as the turn's reply to the message that opened it.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "./helpers/embedded-postgres.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "../services/heartbeat/run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../services/heartbeat/run-lifecycle.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "../services/heartbeat/workspaces.js";
import { nativeFinalReplyKey } from "../services/heartbeat-run-summary.js";
import { issueService } from "../services/issues.js";
import { NATIVE_FINALIZATION_SCHEMA } from "@paperclipai/shared";
import * as usageReceipts from "../services/usage-receipts.js";

vi.mock("../services/live-events.js", () => ({ publishLiveEvent: vi.fn() }));

type Dependencies = HeartbeatRunCompletionDependencies;

// Run completion's own collaborators that this case does not exercise answer as idle. The presentation path under
// test is real: the final-message lookup, the run comment lookup and the comment write all read and write Postgres.
function dependencies(db: Db): Dependencies {
  const state = createHeartbeatRunState(db);
  const lifecycleDeps = {
    ...state, ...createHeartbeatRunPreparation(db),
    issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() },
    recovery: { escalateStrandedAssignedIssue: vi.fn() },
    companySkills: { completeTestRunForIssue: vi.fn() },
    budgets: { getInvocationBlock: vi.fn(async () => null) },
    treeControlSvc: { getActivePauseHoldGate: vi.fn(async () => null) },
    enqueueWakeup: vi.fn(),
    getCurrentUserRedactionOptions: vi.fn<HeartbeatLifecycleDependencies["getCurrentUserRedactionOptions"]>(async () => ({ enabled: false })),
    getAgentInvokability: vi.fn<HeartbeatLifecycleDependencies["getAgentInvokability"]>(async () => ({ invokable: true })),
    emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {},
  } satisfies HeartbeatLifecycleDependencies;
  const lifecycle = createHeartbeatLifecycle(db, lifecycleDeps);
  return {
    ...state, ...lifecycle,
    classifyAndPersistRunLiveness: async run => run,
    completeSkillTestRunForHeartbeatOutcome: async () => null,
    refreshContinuationSummaryForRun: async () => null,
    finalizeIssueCommentPolicy: async () => ({ outcome: "not_applicable", queuedRun: null }),
    handleIssueReviewPathDisposition: async () => undefined,
    handleRunLivenessContinuation: vi.fn<Dependencies["handleRunLivenessContinuation"]>(),
    handleSuccessfulRunHandoff: vi.fn<Dependencies["handleSuccessfulRunHandoff"]>(),
    updateRuntimeState: vi.fn<Dependencies["updateRuntimeState"]>(),
    scheduleBoundedRetryForRun: vi.fn<Dependencies["scheduleBoundedRetryForRun"]>(),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: async () => null,
    timerClaimWasFirstHeartbeat: () => undefined,
    releaseIssueExecutionAndPromote: async () => undefined,
    finalizeAgentStatus: async () => undefined,
    enqueueWakeup: vi.fn<Dependencies["enqueueWakeup"]>(),
    issuesSvc: { addComment: issueService(db).addComment },
    recovery: { reconcileLegacyContinuation: vi.fn<Dependencies["recovery"]["reconcileLegacyContinuation"]>(),
      reconcileResolvedDependencyWakeBackstop: vi.fn<Dependencies["recovery"]["reconcileResolvedDependencyWakeBackstop"]>() },
    getCurrentUserRedactionOptions: lifecycleDeps.getCurrentUserRedactionOptions,
    budgetHooks: {},
    runLogStore: { finalize: async () => ({ bytes: 1, sha256: "log-hash", compressed: false }) },
    traceStore: { finalize: vi.fn<Dependencies["traceStore"]["finalize"]>() },
    processRunCancellationSettlements: new Map(),
    failedProcessRunCancellations: new Map(),
  } satisfies Dependencies;
}

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported && !process.env.PAPERCLIP_TEST_DATABASE_URL)("a Pi turn stopped by a Board Pause", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    // Keep the accounting transaction real without reading provider receipt files.
    vi.spyOn(usageReceipts, "indexPendingUsageReceipts").mockResolvedValue(new Map());
    vi.spyOn(usageReceipts, "recoverPendingRunUsageReceipts").mockResolvedValue([]);
    const external = process.env.PAPERCLIP_TEST_DATABASE_URL;
    if (external) db = createDb(external);
    else {
      database = await startEmbeddedPostgresTestDatabase("paperclip-pause-turn-stopped-reply");
      db = createDb(database.connectionString);
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.restoreAllMocks(); });

  /** A task's Pi run whose turn was interrupted: `mark` is the run's mark of who stopped the turn. */
  async function stoppedPiTurn(mark: "pauseTurnStop" | "personStop") {
    const requestedAt = new Date(Date.now() - 5_000).toISOString();
    const [company] = await db.insert(companies).values({ name: "Pause", issuePrefix: `P${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Pi worker", adapterType: "paperclip_runner" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Write the summary", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    const [opening] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorType: "user",
      authorUserId: "local-board", body: "Please write the summary." }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand",
      status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, wakeupRequestId: wake.id,
      status: "running", runtimeMode: "native", nativeIssueId: issue.id, nextEventSeq: 2,
      contextSnapshot: { issueId: issue.id, wakeCommentId: opening.id },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      resultJson: mark === "pauseTurnStop" ? { pauseTurnStop: { requestedAt } } : { personStop: { requestedAt, userId: "local-board" } },
    }).returning();
    // Pi's answer to the interrupt, as the runner records it.
    const turnId = `turn-${randomUUID()}`, itemId = `${turnId}:stopped`, sourceEventId = `event-${randomUUID()}`;
    await db.insert(heartbeatRunEvents).values({ companyId: company.id, runId: run.id, agentId: agent.id, seq: 1,
      eventType: "item.completed", sourceEventId, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceEventId,
        eventType: "item.completed", runId: run.id, turnId, itemId,
        payload: { kind: "agentMessage", channel: "final", text: "Stopped.", item: { id: itemId, type: "agentMessage", text: "Stopped." } } } } });
    const stoppedResult = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review", summary: "Stopped.",
      completionClaim: { contractRevision: "1", objectiveSatisfied: false, criteria: [],
        remainingWork: [{ description: "Review the stopped Pi run and continue the task.", blocksCompletion: true }] },
      evidence: [], verification: [], artifacts: [], runnerFallback: true,
      attentionRequests: [{ kind: "review", summary: "Review the stopped Pi run before continuing.", ownerClass: "human" }] };
    const input: CompleteHeartbeatRunInput = {
      run, agent, issueId: issue.id, issueRef: issue, signal: new AbortController().signal,
      output: { handle: { store: "local_file", logRef: "test-log" }, outputProgressState: { pending: { bytes: 1 } },
        flushOutputProgress: async () => {}, stdoutExcerpt: "", stderrExcerpt: "" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: issue.id,
        configuredModel: "test-model",
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType, effectiveAdapterConfig: {},
          agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null,
          routineEnv: null, runtimeSkills: [] }),
      },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false, sessionId: "pi-session", sessionParams: { sessionId: "pi-session" },
        provider: "pi_rpc", model: "test-model", resultJson: { finalizationPhase: "committed" },
        // The native finalizer's committed outcome: the turn stopped before it finished the work.
        nativeFinalization: { schema: NATIVE_FINALIZATION_SCHEMA, runtimeMode: "native", runId: run.id, issueId: issue.id,
          companyId: company.id, result: stoppedResult, terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed",
            runTerminalState: "succeeded", reportedWorkDisposition: "needs_review" },
          turnId, sourceInstanceId: "runner-1", normalizedSessionId: "pi-session", providerSessionId: null, driverKind: "pi_rpc",
          driverVersion: "test", nativeEventCount: 1, highestContiguousSourceSeq: 1, workspaceFinalizeStatus: "succeeded" } },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
      configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false },
      providerTraceCapture: false, onProviderTraceFinalized: vi.fn(),
      issueContext: await createHeartbeatRunPreparation(db).getIssueExecutionContext(company.id, issue.id), onLog: async () => {},
    };
    await createHeartbeatRunCompletion(db, dependencies(db)).completeRun(input);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const posted = await db.select().from(issueComments)
      .where(and(eq(issueComments.issueId, issue.id), eq(issueComments.createdByRunId, run.id)));
    return { run: after!, posted, replyKey: nativeFinalReplyKey(run.id, itemId), sourceEventId };
  }

  // The control: a person's Stop already gets the marker's receipt.
  it.each(["personStop", "pauseTurnStop"] as const)("%s: records Pi's Stopped. as the Stop notice, not the opening's reply", async mark => {
    const { run, posted, replyKey, sourceEventId } = await stoppedPiTurn(mark);
    expect(run.status).toBe("succeeded");
    expect(posted.map(comment => comment.body)).toEqual(["Stopped."]);
    // The marker's exact receipt: readers tell a Stop notice from an answer by it.
    expect(posted[0]!.clientRequestId).toBe(replyKey);
    expect(run.resultJson).toMatchObject({ presentationDecision: { chosenSource: "final_agent_message", commentAction: "create",
      commentId: posted[0]!.id, sourceEventId } });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
