// Ours (fork-only): what a native run's model receives is masked with every value registered for the task's runs and
// this run, in both registries (provider-input-redaction.ts), including a value this run's environment resolved to.
// Projections that carried the stored text as is: (G1) the task brief's title and description, (G2) the continuation's
// objective and latest message when no wake comment carries them, (G3) a saved answer the run takes as an interaction
// response, (G4) a planning run's plan and review context, and (G5) the fresh-session handoff of earlier messages, which
// the runner prepends to the first turn. Only text is masked: ids, kinds, modes and receipts stay as they are, even when a
// registered value happens to contain one. The stored task, comments and answers keep their original text. Each case
// reads the text the session's first turn is started with (session.startTurn), as well as the selected input.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues,
  issueThreadInteractions, type Db } from "@paperclipai/db";
import { eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeRuntimeContext } from "../native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../native-runtime/runtime-context.test-fixture.js";
import { prepareNativeWorkspaceSync } from "../native-runtime/native-workspace-sync.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { buildNativeModelEnvelope, canonicalNativeRuntimeContextDigest, executeNativeSession } from "../../vendor/paperclip-runner/index.js";
import { createNativeSessionHandoffLoader } from "../native-runtime/native-session-handoff.js";
import { documentService } from "../documents.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";
import { projectHumanInteractionResponse } from "../execution-continuation.js";
import { nativeSha256 } from "../native-runtime/canonical.js";

// The runtime-selection suite's boundaries: filesystem materialization and sandbox synchronization only.
vi.mock("../native-runtime/runtime-context.js", async (original) => ({
  ...await original<typeof import("../native-runtime/runtime-context.js")>(),
  buildNativeRuntimeContext: vi.fn(async () => nativeRuntimeContextFixture()),
}));
vi.mock("../native-runtime/native-workspace-sync.js", async (original) => ({
  ...await original<typeof import("../native-runtime/native-workspace-sync.js")>(),
  prepareNativeWorkspaceSync: vi.fn(async () => null),
}));

// A value this run's environment resolved to (its output registry only). Letters only, never key-shaped.
const NEW_TO_RUN = "PLKMJNHBGVFCDXSZPLKMJNHBGV";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("what a native run's model receives is masked", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let instructionRoot: string;
  beforeAll(async () => {
    instructionRoot = await mkdtemp(join(tmpdir(), "paperclip-provider-mask-instructions-"));
    await writeFile(join(instructionRoot, "AGENTS.md"), "Complete the assigned task.\n");
    database = await startEmbeddedPostgresTestDatabase("paperclip-runtime-selection-provider-mask");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); if (instructionRoot) await rm(instructionRoot, { recursive: true, force: true }); });
  beforeEach(() => {
    vi.mocked(prepareNativeWorkspaceSync).mockResolvedValue(null);
    vi.mocked(buildNativeRuntimeContext).mockImplementation(async () => {
      const context = nativeRuntimeContextFixture();
      context.instructions.bundle.rootPath = instructionRoot;
      return { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) };
    });
  });

  /** A task with a running native run whose environment resolved NEW_TO_RUN (registered before selection). */
  async function fixture(issueText: { title?: string; description?: string; workMode?: "standard" | "planning" } = {}, registered = [NEW_TO_RUN]) {
    const [company] = await db.insert(companies).values({ name: "Provider mask", issuePrefix: `M${randomUUID().slice(0, 4).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Assistant", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.6-luna" } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: issueText.title ?? "Complete this task",
      description: issueText.description ?? "Preserve the requested work", assigneeAgentId: agent!.id,
      ...(issueText.workMode ? { workMode: issueText.workMode } : {}) }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, issueId: issue!.id, scopeKind: "issue",
      status: "running", contextSnapshot: { issueId: issue!.id, taskId: issue!.id } }).returning();
    await createRunOutputSecretStore(db).registerAll(company!.id, run!.id, registered);
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run: run!, agent: agent!,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true, runtimeConfig: {}, adapterConfig: agent!.adapterConfig,
        agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext: null, context: { paperclipTaskMarkdown: "Complete this task" }, executionContinuation: null,
        safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false,
        getFreshSessionHandoff: vi.fn(async () => "Earlier context") },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: "/tmp/paperclip-provider-mask", repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: company!.id, environmentId: null, executionWorkspaceId: null, issueId: issue!.id,
          heartbeatRunId: run!.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now,
          expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } },
      },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: { addComment: vi.fn() }, runtimeEnv: {}, onAdapterEvent: vi.fn(async () => {}),
      onNativeLifecycleSelected: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeOwnershipHeld: vi.fn(), stopControllerLease: vi.fn(),
    } as HeartbeatRuntimeSelectionInput;
    return { input, issue: issue!, run: run!, agent: agent!, companyId: company!.id };
  }

  /** The text the session's first turn is started with: the runner builds it from the selected input and prepends the
   * fresh-session handoff (native-session-runtime.ts). The fake session records it and ends the run there. */
  async function startTurnText(execution: Parameters<typeof executeNativeSession>[0]["input"],
    getFreshSessionHandoff: (() => Promise<string | null>) | undefined) {
    const texts: string[] = [];
    const identity = { runId: execution.binding.runId, sessionId: "session-mask", companyId: execution.binding.companyId,
      issueId: execution.binding.issueId, agentId: execution.binding.agentId };
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const session = {
      identity: () => identity, async capabilities() { return capabilities; },
      async *events() { /* none: the turn is recorded, then the run ends */ },
      async startTurn(input: { message: { text: string } }) { texts.push(input.message.text); throw new Error("turn_recorded"); },
      async result() { throw new Error("turn_recorded"); },
      async snapshot() {
        return { backendKind: "mock", sessionId: "session-mask", identity, providerSessionId: "provider-mask", cursor: null,
          activeTurnId: null, semanticResult: null, terminal: null, terminalTurns: [], pendingRuntimeRequests: [], lineage: [] };
      },
      async close() {},
    };
    const backend = {
      async descriptor() { return { kind: "mock", name: "mask-probe", version: "1", capabilities,
        runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async openSession() { return session; },
    };
    const port = {
      async openRun() {}, async checkpointSession() {},
      async appendEvent(event: { sourceSeq: number }) { return { cursor: event.sourceSeq, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
      async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; },
      async completeRun() {},
    };
    await executeNativeSession({ input: execution, backend: backend as never, controlPlane: port as never, getFreshSessionHandoff,
      runnerInstanceId: "runner-mask", controlPlaneInstanceId: "control-mask" }).catch(() => undefined);
    expect(texts).toHaveLength(1);
    return texts[0]!;
  }

  /** What the model receives: the first turn's text, and the selected input's serializations (fresh and resumed). */
  async function modelReceives(input: HeartbeatRuntimeSelectionInput) {
    const selected = await selectHeartbeatRuntime(db, input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected native selection");
    const execution = selected.nativeExecution;
    const turn = await startTurnText(execution, selected.getNativeFreshSessionHandoff);
    return JSON.stringify([turn, buildNativeModelEnvelope(execution), buildNativeModelEnvelope(execution, { resumedSession: true }),
      execution.task, execution.completionContract.contract, execution.interactionResponses, ("planningContext" in execution ? execution.planningContext : null)]);
  }

  it("(G1) the task brief's title and description", async () => {
    const f = await fixture({ title: `Rotate ${NEW_TO_RUN} today`, description: `The key ${NEW_TO_RUN} leaked; rotate it.` });
    const sent = await modelReceives(f.input);
    const [stored] = await db.select().from(issues).where(eq(issues.id, f.issue.id));
    expect({ sent: sent.includes(NEW_TO_RUN), keepsTheRest: sent.includes("leaked; rotate it."),
      storedKept: stored!.description!.includes(NEW_TO_RUN) }).toEqual({ sent: false, keepsTheRest: true, storedKept: true });
  }, 120_000);

  it("(G2) the continuation's objective and latest message when no wake comment carries them", async () => {
    const f = await fixture();
    const messageId = randomUUID();
    f.input.task.executionContinuation = {
      objective: `Deploy with ${NEW_TO_RUN} once tests pass`,
      messages: [{ id: messageId, authorType: "user", createdByRunId: null, deleted: false, body: `Also use ${NEW_TO_RUN} for staging` }],
      humanResponses: [], trigger: { kind: "assignment" },
    } as never;
    const sent = await modelReceives(f.input);
    expect({ sent: sent.includes(NEW_TO_RUN), keepsTheRest: sent.includes("for staging") || sent.includes("once tests pass") })
      .toEqual({ sent: false, keepsTheRest: true });
  }, 120_000);

  it("(G3) a saved answer the run takes as an interaction response", async () => {
    const f = await fixture();
    const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id, kind: "ask_user_questions",
      sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "why", prompt: "Which key?", selectionMode: "single", required: true, allowOther: true, options: [{ id: "a", label: "The old one" }] }] },
      result: { version: 1, answers: [{ questionId: "why", optionIds: [], otherText: `use ${NEW_TO_RUN}` }] } }).returning();
    f.input.task.context.interactionId = interaction!.id;
    const sent = await modelReceives(f.input);
    const [stored] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction!.id));
    expect({ sent: sent.includes(NEW_TO_RUN), answered: sent.includes(interaction!.id),
      storedKept: JSON.stringify(stored!.result).includes(NEW_TO_RUN) }).toEqual({ sent: false, answered: true, storedKept: true });
  }, 120_000);

  it("(G4) a planning run's plan", async () => {
    const f = await fixture({ workMode: "planning" });
    await documentService(db).upsertIssueDocument({ issueId: f.issue.id, key: "plan", title: "Plan", format: "markdown",
      body: `1. Rotate ${NEW_TO_RUN}\n2. Redeploy the service`, baseRevisionId: null });
    const sent = await modelReceives(f.input);
    expect({ sent: sent.includes(NEW_TO_RUN), keepsTheRest: sent.includes("Redeploy the service") }).toEqual({ sent: false, keepsTheRest: true });
  }, 120_000);

  it("(G5) the fresh-session handoff of earlier messages, prepended to the first turn", async () => {
    const f = await fixture();
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issue.id, authorType: "user", authorUserId: "task-owner",
      body: `Earlier: the staging key is ${NEW_TO_RUN}, keep it handy`, createdAt: new Date(Date.now() - 120_000) });
    f.input.session.getFreshSessionHandoff = createNativeSessionHandoffLoader({ db, companyId: f.companyId, issueId: f.issue.id,
      agentId: f.agent.id, before: new Date() });
    const sent = await modelReceives(f.input);
    expect({ sent: sent.includes(NEW_TO_RUN), handoff: sent.includes("keep it handy") }).toEqual({ sent: false, handoff: true });
  }, 120_000);

  it("only text is masked: a work mode that a registered value happens to contain stays as it is", async () => {
    // A letters-only value that contains the work mode "standard".
    const f = await fixture({}, ["QWRTXstandardZMNPKLHGV"]);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected native selection");
    expect({ workMode: selected.nativeExecution.task.workMode, issueId: selected.nativeExecution.binding.issueId })
      .toEqual({ workMode: "standard", issueId: f.issue.id });
  }, 120_000);

  it("(3) the opening witness of an answer that holds a registered value is the original's revision, which the settling side checks", async () => {
    const f = await fixture();
    const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id, kind: "ask_user_questions",
      sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "why", prompt: "Which key?", selectionMode: "single", required: true, allowOther: true, options: [{ id: "a", label: "The old one" }] }] },
      result: { version: 1, answers: [{ questionId: "why", optionIds: [], otherText: `use ${NEW_TO_RUN}` }] } }).returning();
    const original = projectHumanInteractionResponse(interaction!)!;
    const continuation = { version: 1, companyId: f.companyId, issueId: f.issue.id,
      trigger: { reason: "issue_interaction_answered", interactionId: interaction!.id, sourceRunId: f.run.id },
      originCommentIds: [], objective: "Carry on.", messages: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      humanResponses: [original], coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } };
    f.input.task.executionContinuation = continuation as never;
    f.input.task.context.paperclipWake = { reason: "issue_interaction_answered", issue: { id: f.issue.id, title: f.issue.title },
      executionContinuation: continuation } as never;
    const sent = await modelReceives(f.input);
    const [saved] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    const witness = (saved!.profile as { nativeOpeningHumanResponses?: { bootstrap?: Record<string, string> } } | null)?.nativeOpeningHumanResponses;
    // The settling side's revision (queued-interaction-response.ts, question-response-delivery.ts openingAnswerRevision).
    const strip = (value: unknown) => JSON.parse(JSON.stringify(value, (_key, item) =>
      typeof item === "string" ? item.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "") : item));
    expect({ sent: sent.includes(NEW_TO_RUN), witnessed: Boolean(witness?.bootstrap?.[interaction!.id]),
      matchesOriginal: witness?.bootstrap?.[interaction!.id] === nativeSha256(strip(original)) })
      .toEqual({ sent: false, witnessed: true, matchesOriginal: true });
  }, 120_000);

  it("(1) a question id that holds a short registered value (a 6-character PIN) fails the selection, and the run's receipts are untouched", async () => {
    const pin = "K7Q2X9";
    const f = await fixture({}, [NEW_TO_RUN, pin]);
    const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id, kind: "ask_user_questions",
      sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: `pin-${pin}`, prompt: "Which PIN?", selectionMode: "single", required: true, allowOther: true, options: [] }] },
      result: { version: 1, answers: [{ questionId: `pin-${pin}`, optionIds: [], otherText: "the plain answer" }] } }).returning();
    const original = projectHumanInteractionResponse(interaction!)!;
    const continuation = { version: 1, companyId: f.companyId, issueId: f.issue.id,
      trigger: { reason: "issue_interaction_answered", interactionId: interaction!.id, sourceRunId: f.run.id },
      originCommentIds: [], objective: "Carry on.", messages: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      humanResponses: [original], coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } };
    f.input.task.executionContinuation = continuation as never;
    f.input.task.context.paperclipWake = { reason: "issue_interaction_answered", issue: { id: f.issue.id, title: f.issue.title },
      executionContinuation: continuation } as never;
    const [before] = await db.select({ profile: heartbeatRuns.runnerProfileJson, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    const outcome = await modelReceives(f.input).then(sent => (sent.includes(pin) ? "sent" : "masked"), (error: Error) => `error:${error.message}`);
    const [after] = await db.select({ profile: heartbeatRuns.runnerProfileJson, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect({ outcome, receipts: after }).toEqual({ outcome: "error:provider_input_id_holds_registered_value", receipts: before });
  }, 120_000);
  // The Pi path: a person's answer goes to the agent by a wake (its delivery recorded fallback_queued / wake_fallback for
  // that wake's run), and the wake's run takes it as an interaction response. A choice id that holds a registered value
  // cannot be sent: the answer is left out and the run starts without it. It must not be lost silently: its delivery
  // fails once and the person is told once.
  it("(4) an answer whose choice id holds a registered value is left out of the wake's selection: the run starts, its wake delivery fails, and the person is told once", async () => {
    const pin = "K7Q2X9";
    const f = await fixture({}, [NEW_TO_RUN, pin]);
    const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id, kind: "ask_user_questions",
      sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which", prompt: "Which one?", selectionMode: "single", required: true, allowOther: false,
        options: [{ id: `opt-${pin}`, label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which", optionIds: [`opt-${pin}`] }] } }).returning();
    // The delivery as the delivery service leaves it once the wake is queued.
    const [delivery] = await db.insert(issueQuestionResponseDeliveries).values({ companyId: f.companyId, issueId: f.issue.id,
      interactionId: interaction!.id, sourceRunId: f.run.id, targetRunId: f.run.id, correlationId: randomUUID(), payloadSha256: "0".repeat(64),
      status: "fallback_queued", deliveryMode: "wake_fallback", attemptCount: 1, acknowledgedAt: new Date() }).returning();
    f.input.task.context.interactionId = interaction!.id;
    const outcome = await modelReceives(f.input).then(sent => (sent.includes(pin) ? "sent" : "masked"), (error: Error) => `error:${error.message}`);
    const [after] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
    const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id)))
      .filter(comment => (comment.presentation as { title?: string } | null)?.title === "Answer not sent");
    // The same refusal again (the wake run retried) adds no second notice.
    await modelReceives(f.input).catch(() => undefined);
    const noticesAfterRetry = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id)))
      .filter(comment => (comment.presentation as { title?: string } | null)?.title === "Answer not sent").length;
    expect({ outcome, delivery: { status: after!.status, code: after!.lastErrorCode, errors: after!.errorCount },
      notices: notices.length, noticesAfterRetry, tellsWhy: notices[0]?.body.includes("named with one of this task's secret values") ?? false })
      .toEqual({ outcome: "masked",
        delivery: { status: "failed", code: "provider_input_id_holds_registered_value", errors: 1 }, notices: 1, noticesAfterRetry: 1, tellsWhy: true });
  }, 120_000);

  // A refusal elsewhere in the selection (here a copy of the continuation that still holds a refused card) fails only
  // the carried answers whose own card is refused: a safe card the run also carries stays owed, with no notice.
  it("(5) a refused selection fails only the carried answer whose card holds the value; its safe sibling stays owed", async () => {
    const pin = "K7Q2X9";
    const f = await fixture({}, [NEW_TO_RUN, pin]);
    const card = async (questionId: string) => (await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id,
      kind: "ask_user_questions", sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: questionId, prompt: "Which one?", selectionMode: "single", required: true, allowOther: true, options: [] }] },
      result: { version: 1, answers: [{ questionId, optionIds: [], otherText: "the plain answer" }] } }).returning())[0]!;
    const refused = await card(`pin-${pin}`), safe = await card("which");
    const deliveries = await db.insert(issueQuestionResponseDeliveries).values([refused, safe].map(interaction => ({ companyId: f.companyId,
      issueId: f.issue.id, interactionId: interaction.id, sourceRunId: f.run.id, targetRunId: f.run.id, correlationId: randomUUID(),
      payloadSha256: "0".repeat(64), status: "fallback_queued", deliveryMode: "wake_fallback", attemptCount: 1, acknowledgedAt: new Date() }))).returning();
    const continuation = { version: 1, companyId: f.companyId, issueId: f.issue.id,
      trigger: { reason: "issue_commented", interactionId: null, sourceRunId: f.run.id },
      originCommentIds: [], objective: "Carry on.", messages: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      humanResponses: [projectHumanInteractionResponse(refused)!], coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } };
    f.input.task.executionContinuation = continuation as never;
    const outcome = await modelReceives(f.input).then(() => "started", (error: Error) => `error:${error.message}`);
    const after = await db.select().from(issueQuestionResponseDeliveries)
      .where(inArray(issueQuestionResponseDeliveries.id, deliveries.map(row => row.id)));
    const status = (id: string) => after.find(row => row.interactionId === id)?.status;
    const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id)))
      .filter(comment => (comment.presentation as { title?: string } | null)?.title === "Answer not sent").length;
    expect({ outcome, refused: status(refused.id), safe: status(safe.id), notices })
      .toEqual({ outcome: "error:provider_input_id_holds_registered_value", refused: "failed", safe: "fallback_queued", notices: 1 });
  }, 120_000);
});
