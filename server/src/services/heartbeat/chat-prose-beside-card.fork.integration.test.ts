import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { budgetService } from "../budgets.js";
import { companySkillService } from "../company-skills.js";
import { issueService } from "../issues.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { recoveryService } from "../recovery/service.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput } from "./run-completion.js";

const support = await getEmbeddedPostgresTestSupport();
const answer = "I checked both projects. The billing one owns this; the card asks you to confirm the move.";

describe.skipIf(!support.supported)("live completion of a chat with its own card", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-prose-beside-card-live-");
    db = createDb(database.connectionString);
    // The real comment writer records the person the run acts for.
    await db.insert(authUsers).values({ id: "local-board", name: "Chat owner", email: "owner@example.test",
      createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  afterEach(() => { vi.unstubAllEnvs(); });

  // As in native-live-reply-masked, use the real run state, lifecycle, event reader and comment writer.
  function completion() {
    const enqueueWakeup: HeartbeatLifecycleDependencies["enqueueWakeup"] = async () => null;
    const issuesSvc = issueService(db);
    const recovery = recoveryService(db, { enqueueWakeup });
    const state = createHeartbeatRunState(db);
    const getCurrentUserRedactionOptions = async () => ({ enabled: false });
    const lifecycle = createHeartbeatLifecycle(db, {
      ...state, ...createHeartbeatRunPreparation(db), issuesSvc, recovery, companySkills: companySkillService(db),
      budgets: budgetService(db), treeControlSvc: issueTreeControlService(db), enqueueWakeup, getCurrentUserRedactionOptions,
      getAgentInvokability: async () => ({ invokable: true }), emitTerminalAgentTaskRun: () => {}, budgetHooks: {},
    });
    return createHeartbeatRunCompletion(db, {
      ...state, ...lifecycle, issuesSvc, recovery, enqueueWakeup, getCurrentUserRedactionOptions, budgetHooks: {},
      scheduleBoundedRetryForRun: async () => ({ outcome: "not_scheduled", reason: "test", issueId: null }),
      scheduleInteractionContinuationInfrastructureRetryIfEligible: async () => null,
      timerClaimWasFirstHeartbeat: () => undefined,
      releaseIssueExecutionAndPromote: async () => undefined,
      finalizeAgentStatus: async () => undefined,
      runLogStore: { finalize: async () => ({ bytes: 0, sha256: "empty", compressed: false }) },
      traceStore: { finalize: async () => null },
      processRunCancellationSettlements: new Map(), failedProcessRunCancellations: new Map(),
    });
  }

  async function liveRun(setting: string | undefined, prose: "final" | "commentary" | "none" = "final", report = false) {
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", setting);
    const [company] = await db.insert(companies).values({ name: "Completion", issuePrefix: `CPB${randomUUID().slice(0, 6)}` }).returning();
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Chat agent", adapterType: "paperclip_runner" }).returning();
    const agentId = agent.id;
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "claimed" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: "local-board", conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "active" }).returning();
    const sessionId = randomUUID(), turnId = randomUUID();
    const deliveryId = report ? randomUUID() : null;
    const items = [
      { id: `${turnId}:input:opening`, kind: "userMessage", text: "Which model?" },
      ...(prose === "none" ? [] : [{ id: `${turnId}:m1:b1`, kind: "agentMessage", text: answer,
        channel: prose === "final" ? "final" : "progress", providerPhase: prose === "final" ? "final_answer" : "commentary" }]),
      { id: `${turnId}:tool:card`, kind: "dynamicToolCall" },
      { id: `${turnId}:interrupt:1`, kind: "interrupt_acknowledgement" },
    ];
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, wakeupRequestId: wake.id, status: "running", runtimeMode: "native",
      nativeIssueId: issue.id, nativeSessionId: sessionId, responsibleUserId: "local-board",
      nextEventSeq: items.length + 1, contextSnapshot: { issueId: issue.id, conversationSessionGeneration: 0,
        ...(deliveryId ? { chatCompletionDeliveryIds: [deliveryId] } : {}) } }).returning();
    await issueThreadInteractionService(db).create(issue, { kind: "ask_user_questions", sourceRunId: run.id, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "model", prompt: "Which model?", selectionMode: "single", required: true,
        options: [{ id: "flash", label: "Flash" }] }] } }, { agentId, runId: run.id });
    for (const [index, { id: itemId, ...payload }] of items.entries()) {
      const seq = index + 1, sourceEventId = `${run.id}:${seq}`;
      await db.insert(heartbeatRunEvents).values({ companyId, runId: run.id, agentId, seq, eventType: "item.completed",
        stream: "system", level: "info", sourceEventId, protocolSchemaVersion: 1,
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", sourceKind: "runner",
          sourceEventId, runId: run.id, normalizedSessionId: sessionId, turnId, itemId,
          payload: { ...payload, item: { id: itemId, type: payload.kind, status: "completed" } } } } });
    }
    if (deliveryId) {
      const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "done", completedAt: new Date() }).returning();
      await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id, conversationId: issue.id, agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId: task.id, statusVersion: 1, status: "queued", targetRunId: run.id });
    }
    const input = {
      run, agent, issueId: issue.id, issueRef: issue, signal: new AbortController().signal,
      output: { handle: null, outputProgressState: { pending: null }, flushOutputProgress: async () => {}, stdoutExcerpt: "", stderrExcerpt: "" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null,
        configuredModel: "test-model", sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType,
          effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null,
          environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false, resultJson: {
        nativeResult: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Waiting for the answer.",
          continuation: { kind: "response_wake", summary: "Wait for the answer.", idempotencyKey: "own-card-wait" } },
        finalizationPhase: "committed", finalizationReasonCode: "governed_response_waiting" } },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
      configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false },
      providerTraceCapture: false, onProviderTraceFinalized: () => {},
      issueContext: await createHeartbeatRunPreparation(db).getIssueExecutionContext(companyId, issue.id),
      onLog: async (stream, message) => {
        if (stream === "stderr" && message.includes("Failed to resolve run presentation")) throw new Error("Run presentation failed");
      },
    } as CompleteHeartbeatRunInput;
    await completion().completeRun(input);
    const posted = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issue.id), eq(issueComments.createdByRunId, run.id)));
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const [after] = await db.select().from(issues).where(eq(issues.id, issue.id));
    const cards = await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issue.id));
    expect(cards).toEqual([{ status: "pending" }]);
    expect(after.conversationState).toBe("waiting");
    const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issue.id), eq(issueComments.authorType, "system")));
    const [delivery] = deliveryId ? await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, deliveryId)) : [];
    return { posted: posted.map(comment => comment.body), decision: saved.resultJson?.presentationDecision,
      notices: notices.map(comment => comment.body), deliveryStatus: delivery?.status };
  }

  it("posts the final message once and leaves the card pending", async () => {
    const settled = await liveRun("1");
    expect(settled.posted, JSON.stringify(settled.decision)).toEqual([answer]);
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "create" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("shows the parked turn's commentary once without claiming a reply or a queued completion report", async () => {
    const settled = await liveRun("1", "commentary", true);
    expect(settled.posted).toEqual([answer]);
    expect(settled.decision).toMatchObject({ commentId: null, commentAction: "none" });
    expect(settled.deliveryStatus).toBe("queued");
    expect(settled.notices).toEqual([]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("posts what was written before the card by default, and leaves it in the run log only when the deployment says so", async () => {
    expect((await liveRun(undefined, "commentary")).posted).toEqual([answer]);
    expect((await liveRun("0", "commentary")).posted).toEqual([]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("posts only the fixed notice for a card alone", async () => {
    const settled = await liveRun("1", "none");
    expect(settled.posted).toEqual([]);
    expect(settled.notices).toHaveLength(1);
    expect(settled.notices[0]).toContain("Waiting for you:");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it.each([undefined, "0"])("posts the answer written after the card also without the setting (%j)", async setting => {
    const settled = await liveRun(setting);
    expect(settled.posted, JSON.stringify(settled.decision)).toEqual([answer]);
    expect(settled.decision).toMatchObject({ chosenSource: "final_agent_message", commentAction: "create" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
