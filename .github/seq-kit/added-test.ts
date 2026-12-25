import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, agentTaskSessions, authUsers, companyMemberships, chatCompletionDeliveries, chatTaskHandoffs, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";
import { releaseUncoveredSteeredWakes, restoreHeldOnClosedCards } from "../steered-wake-release.js";
import { createWakeQueue, type WakeQueueDeps } from "../../modules/wake-queue/index.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { mergeCoalescedContextSnapshot } from "../heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../heartbeat/queue.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { runningProcesses } from "../../adapters/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { configureAgentLifecycle } from "../agent-lifecycle.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { promoteDeferredWorkIntents } from "../work-intent-outbox.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { issueRoutes } from "../../routes/issues.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { tmpdir } from "node:os";
import { errorHandler } from "../../middleware/index.js";
import express from "express";
import request from "supertest";
import { conversationOwedInputs } from "../conversation-owed-input.js";
import { personRetryOwedQuestionIds } from "../fresh-continuation-retry-fold.js";
import { materializeNativeInteractionResponses } from "./native-interaction-bridge.js";
import { returnQueuedStopInput } from "../person-stop-before-turn.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeCompletionContract, NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { settleReportedChatCompletions } from "../chat-completion-delivery.js";
import { readBoardQueuedComments } from "../../modules/wake-queue/index.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A chat run answers the person in prose, and in the same turn makes its own approval card or ends "yielded". What the person reads in the chat is what these cases pin down (real
// PostgreSQL, the real finalizer and chat-response recovery). The control case shows the same run with no card and a finished turn: its final text IS saved to the chat.
suite("the final text of a chat run that makes its own card or ends yielded", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-final-own-card-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });
  afterEach(() => { vi.unstubAllEnvs(); });

  const OPENING_ANSWER = "I set an imaginary last-frost date of April 15 and worked out the planting dates for each bed.";
  const FINAL = "I looked at both projects. The billing one owns this: I made a card to confirm the move, and I am waiting for your answer on it.";

  // What a real Pi chat turn records when the model writes, makes its card, and is parked at the card: the prose is a COMMENTARY item (channel progress), there is no final item,
  // and the run's result is the server's own governed wait (yielded, turn completed).
  const COMMENTARY = "I checked both projects. Billing owns this, so I am asking you to confirm the move.";

  type Chat = { companyId: string; agentId: string; issueId: string };
  const chatAgent = (chat: Chat) => and(eq(agents.companyId, chat.companyId), eq(agents.id, chat.agentId));
  const chatIssue = (chat: Chat) => and(eq(issues.companyId, chat.companyId), eq(issues.conversationAgentId, chat.agentId), eq(issues.id, chat.issueId));
  const chatCards = (chat: Chat) => and(eq(issueThreadInteractions.companyId, chat.companyId),
    eq(issueThreadInteractions.createdByAgentId, chat.agentId), eq(issueThreadInteractions.issueId, chat.issueId));
  const chatRuns = (chat: Chat) => and(eq(heartbeatRuns.companyId, chat.companyId), eq(heartbeatRuns.agentId, chat.agentId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${chat.issueId}`);
  const chatWakes = (chat: Chat) => and(eq(agentWakeupRequests.companyId, chat.companyId), eq(agentWakeupRequests.agentId, chat.agentId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${chat.issueId}`);

  // The delivery row has no agent column. Its handoff identifies both the receiving agent and chat.
  async function deliveryStatus(chat: Chat, deliveryId: string) {
    const [delivery] = await db.select({ status: chatCompletionDeliveries.status }).from(chatCompletionDeliveries)
      .innerJoin(chatTaskHandoffs, and(eq(chatTaskHandoffs.companyId, chatCompletionDeliveries.companyId),
        eq(chatTaskHandoffs.taskId, chatCompletionDeliveries.taskId)))
      .where(and(eq(chatCompletionDeliveries.companyId, chat.companyId), eq(chatCompletionDeliveries.id, deliveryId),
        eq(chatTaskHandoffs.agentId, chat.agentId), eq(chatTaskHandoffs.conversationId, chat.issueId)));
    return delivery!.status;
  }

  const resolveSessionBeforeForWakeup: WakeQueueDeps["resolveSessionBeforeForWakeup"] = async ({ companyId, agentId, taskKey }) => {
    const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    return agent && taskKey ? createHeartbeatRunState(db).resolveSessionBeforeForWakeup(agent, taskKey) : null;
  };

  /** The wake queue as the server builds it, for its run-end release and drain. */
  function wakeQueue(userId: string) {
    return createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never);
  }

  async function chatRun(input: { disposition: "done" | "yielded"; ownCard: boolean; steered?: boolean; setting?: string;
    parked?: boolean; commentary?: string[]; replay?: boolean; ackedSteer?: "read" | "unread"; delivery?: boolean; cardAnswered?: boolean; cardAsksAbout?: "opening" | "steer"; finalThenSteer?: "before" | "after"; cardClosed?: "cancelled" | "expired" | "dismissed"; steerEnteredAfterCard?: boolean; cardLeftPending?: boolean; cardCallUnrecorded?: boolean; parkedCardRecorded?: boolean; cardKind?: "request_confirmation"; cardPolicy?: string; cardUnbound?: boolean; progressNote?: boolean; drain?: boolean;
    aroundRelease?: (chat: Chat & { cardId: string; userId: string; release: () => Promise<unknown> }) => Promise<void> }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID(), sessionId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    // The deployment setting: on for these cases (the upstream rule is the default and is covered by the control below).
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", input.setting ?? "1");
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active", conversationSessionGeneration: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId, runtimeMode: "native", status: "running", responsibleUserId: userId,
      contextSnapshot: { issueId, conversationSessionGeneration: 1 } });
    const chat = { companyId, agentId, issueId };
    const sourceRun = and(chatRuns(chat), eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(chatIssue(chat));
    let cardId: string | null = null;
    if (input.ownCard) {
      cardId = randomUUID();
      await db.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, sourceRunId: runId, kind: input.cardKind ?? "ask_user_questions", status: "pending", createdByAgentId: agentId,
        title: "Which project?", ...(input.cardPolicy ? { continuationPolicy: input.cardPolicy } : {}),
        payload: input.cardKind === "request_confirmation" ? { version: 1, prompt: "Move it to billing?" } : { version: 1, questions: [{ id: "q1", prompt: "Move it to billing?", selectionMode: "single",
          options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } });
    }
    const FIRST = "I started on the move.";
    const event = (seq: number, itemId: string, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType: "item.completed",
      stream: "system", level: "info", sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", sourceKind: "runner", sourceEventId: `${runId}:${seq}`, runId,
        normalizedSessionId: sessionId, turnId, itemId, payload: { ...payload, item: { id: itemId, type: payload.kind, status: "completed", ...(payload.channel ? { channel: payload.channel } : {}) } } } } });
    let steerId: string | null = null;
    let openingId: string | null = null;
    let queueId: string | null = null;
    let deliveryId: string | null = null;
    if (input.steered) {
      // The opening message and its answer, then the person's steered message entering the turn, then the final answering it (the run's own card, if any, is made after it).
      const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Move the work?", createdAt: new Date(Date.now() - 90_000) }).returning();
      const [steer] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Also check billing.", createdAt: new Date(Date.now() - 60_000) }).returning();
      steerId = steer!.id;
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: opening!.id },
        resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", turnId, afterEventSeq: 1, acknowledgedAt: new Date(Date.now() - 59_000).toISOString() } } } })
        .where(sourceRun);
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", sourceEventId: `${runId}:turn`,
        protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId } } });
      await event(2, `${turnId}:m1:b1`, { kind: "agentMessage", channel: "final", text: FIRST, answers: [] });
      await event(3, `${turnId}:input:${steerId}`, { kind: "userMessage", text: "Also check billing." });
      await event(4, `${turnId}:m2:b1`, { kind: "agentMessage", channel: "final", text: FINAL, answers: [steerId] });
    } else if (input.finalThenSteer) {
      // The live record's turn: the opening enters; the provider acknowledges a second message; the model's final answers the opening; then the second message
      // enters the turn ("before": the final was written before it entered) and the model makes the card that message asks for. The turn closes there, with no
      // other final. "after": the same final is written once the message has entered.
      const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Plan the spring garden.", createdAt: new Date(Date.now() - 90_000) }).returning();
      openingId = opening!.id;
      const [steer] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Now ask me one question card about the color.",
        createdAt: new Date(Date.now() - 60_000), updatedAt: new Date(Date.now() - 60_000) }).returning();
      steerId = steer!.id;
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: `conversation-comment:${steerId}`, finishedAt: new Date(Date.now() - 59_000),
        payload: { issueId, commentId: steerId, _paperclipWakeContext: { issueId, wakeCommentId: steerId, wakeCommentIds: [steerId] } } }).returning();
      queueId = wake!.id;
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: openingId },
        resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", queueId, turnId, afterEventSeq: 3,
          acknowledgedAt: new Date(Date.now() - 59_000).toISOString(), combinedOpeningId: openingId } },
          // The card's receipt, as request_human_input saves it: it names the model's tool call that made the card.
          ...(cardId ? { semanticToolReceipts: { "garden-color-card": { operationId: "request_human_input", input: { idempotencyKey: "garden-color-card" },
            result: { disposition: "applied", interaction: { id: cardId } }, ...(input.cardCallUnrecorded ? {} : { callId: `pi-${turnId}-card` }) } } } : {}) } }).where(sourceRun);
      if (cardId) await db.update(issueThreadInteractions).set({ idempotencyKey: "garden-color-card" }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
      const started = (seq: number, itemId: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType: "item.started", stream: "system", level: "info",
        sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId, itemId, payload: { kind: "userMessage" } } } });
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", sourceEventId: `${runId}:turn`,
        protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId } } });
      await started(2, `${turnId}:input:opening`);
      const answer = () => event(input.finalThenSteer === "before" ? 4 : 6, `${turnId}:m1:b1`, { kind: "agentMessage", channel: "final", text: OPENING_ANSWER, answers: [] });
      if (input.finalThenSteer === "before") await answer();
      await started(5, `${turnId}:input:${steerId}`);
      if (input.finalThenSteer === "after") await answer();
      // The model's tool call that made the card: after the second message entered (the model read it, then asked), or before it (the
      // message was acknowledged while the model made the card, and entered the turn only after it).
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: input.steerEnteredAfterCard ? 3 : 9, eventType: "item.started", stream: "system", level: "info",
        sourceEventId: `${runId}:call`, protocolSchemaVersion: 1,
        payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId, itemId: `pi-${turnId}-card`, payload: { kind: "dynamicToolCall" } } } });
      await event(10, `pi-${turnId}-card`, { kind: "dynamicToolCall", text: "" });
      await event(11, `${turnId}:interrupt:1`, { kind: "interrupt_acknowledgement" });
      // The server saves the card when it runs the call, after the model decided: a message that entered in between has an older row than
      // the card, though the model never read it before asking.
      if (cardId && input.steerEnteredAfterCard) await db.update(issueThreadInteractions).set({ createdAt: new Date(Date.now() + 1_000) }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
    } else if (input.parked) {
      // turn.started, the person's message entering the turn, the model's commentary prose, then the tool call that made the card. The turn is cut there: no final item follows.
      // The opening's id sorts after the second message's, so a run's record (a JSON object) lists the second message first.
      const [asked] = await db.insert(issueComments).values({ id: `f${randomUUID().slice(1)}`, companyId, issueId, authorUserId: userId, authorType: "user", body: "Should this move to billing?", createdAt: new Date(Date.now() - 90_000) }).returning();
      openingId = asked!.id;
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: openingId } }).where(sourceRun);
      if (input.delivery) {
        // A finished task's completion report is queued for this run to tell the person.
        const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "done", completedAt: new Date(Date.now() - 120_000) }).returning();
        await db.insert(chatTaskHandoffs).values({ taskId: task!.id, companyId, conversationId: issueId, agentId, sessionGeneration: 1 });
        const [delivered] = await db.insert(chatCompletionDeliveries).values({ companyId, taskId: task!.id, statusVersion: 1, status: "queued", targetRunId: runId }).returning();
        deliveryId = delivered!.id;
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: asked!.id, chatCompletionDeliveryIds: [deliveryId] } }).where(sourceRun);
      }
      if (input.ackedSteer) {
        // A second message of the person, acknowledged into the turn (its wake cancelled, as the real acknowledgement leaves it). "read": it reached the model as an input item before the
        // prose. "unread": it was acknowledged while the card's tool call ran and the turn was cut before the model read it: no input item.
        const [steer] = await db.insert(issueComments).values({ id: `0${randomUUID().slice(1)}`, companyId, issueId, authorUserId: userId, authorType: "user", body: "And also check billing.", createdAt: new Date(Date.now() - 60_000), updatedAt: new Date(Date.now() - 60_000) }).returning();
        steerId = steer!.id;
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
          idempotencyKey: `conversation-comment:${steerId}`, finishedAt: new Date(Date.now() - 59_000),
          payload: { issueId, commentId: steerId, _paperclipWakeContext: { issueId, wakeCommentId: steerId, wakeCommentIds: [steerId] } } }).returning();
        queueId = wake!.id;
        await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", queueId, turnId, afterEventSeq: 2, acknowledgedAt: new Date(Date.now() - 59_000).toISOString() } } } })
          .where(sourceRun);
      }
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", sourceEventId: `${runId}:turn`,
        protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId } } });
      await event(2, `${turnId}:input:opening`, { kind: "userMessage", text: "Should this move to billing?" });
      let seq = 3;
      if (input.ackedSteer === "read") {
        await event(seq++, `${turnId}:m0:b1`, { kind: "agentMessage", channel: "progress", providerPhase: "commentary", text: FIRST });
        const itemId = `${turnId}:input:${steerId}`;
        await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType: "item.started", stream: "system", level: "info",
          sourceEventId: `${runId}:${seq++}`, protocolSchemaVersion: 1,
          payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId, itemId, payload: { kind: "userMessage" } } } });
        await event(seq++, itemId, { kind: "userMessage", text: "And also check billing." });
      }
      for (const [index, text] of (input.commentary ?? [COMMENTARY]).entries()) {
        await event(seq++, `${turnId}:m${index + 1}:b1`, { kind: "agentMessage", channel: "progress", providerPhase: "commentary", text });
      }
      if (input.progressNote) {
        // The model's progress note (report_progress), posted after it read the second message and before it asked: a note, never an answer.
        const [note] = await db.insert(issueComments).values({ companyId, issueId, authorAgentId: agentId, authorType: "agent", createdByRunId: runId,
          body: "**Progress note:** I'm comparing spring planting windows for the beds." }).returning();
        const [current] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun);
        await db.update(heartbeatRuns).set({ resultJson: { ...(current!.resultJson ?? {}), semanticToolReceipts: {
          "progress-1": { operationId: "report_progress", result: { commentId: note!.id } } } } }).where(sourceRun);
      }
      if (input.parkedCardRecorded && cardId) {
        // The card's tool call as the run records it (its item.started names the call), and the card's receipt naming that call. The card asks about
        // the last message the turn read before it (nativeQuestionSourceCommentId).
        await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType: "item.started", stream: "system", level: "info",
          sourceEventId: `${runId}:${seq++}`, protocolSchemaVersion: 1,
          payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId, itemId: `${turnId}:tool:card`, payload: { kind: "dynamicToolCall" } } } });
        // A confirmation made outside a report run is bound to no message (paperclip-runner-tool-authority.ts): `cardUnbound`.
        await db.update(issueThreadInteractions).set({ idempotencyKey: "billing-card", sourceCommentId: input.cardUnbound ? null : steerId ?? openingId }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
        const [current] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun);
        const receipts = ((current!.resultJson ?? {}) as Record<string, unknown>).semanticToolReceipts as Record<string, unknown> | undefined;
        await db.update(heartbeatRuns).set({ resultJson: { ...(current!.resultJson ?? {}), semanticToolReceipts: { ...receipts, "billing-card": { operationId: "request_human_input",
          input: { idempotencyKey: "billing-card" }, result: { disposition: "applied", interaction: { id: cardId } }, callId: `${turnId}:tool:card` } } } })
          .where(sourceRun);
      }
      await event(seq++, `${turnId}:tool:card`, { kind: "dynamicToolCall", text: "" });
      await event(seq, `${turnId}:interrupt:1`, { kind: "interrupt_acknowledgement" });
    } else {
      await event(1, `${turnId}:m2:b1`, { kind: "agentMessage", channel: "final", text: FINAL });
    }
    if (input.cardAnswered && cardId) {
      // The person answers the run's own card while the turn still works. The card is bound to the person message it asks about (for Pi, the last message the
      // turn acknowledged before the card, else the opening: nativeQuestionSourceCommentId), and its answer waits as a deferred wake for the next run, naming
      // that message, as question-response-delivery.ts saves it.
      const sourceCommentId = input.cardAsksAbout === "opening" ? openingId : steerId ?? openingId;
      await db.update(issueThreadInteractions).set({ status: "answered", sourceCommentId, resolvedByUserId: userId, resolvedAt: new Date(Date.now() - 20_000),
        result: { version: 1, answers: [{ questionId: "q1", optionIds: ["yes"] }] } }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
      const wakeContext = { issueId, taskId: issueId, interactionId: cardId, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction",
        sourceCommentId, sourceRunId: runId, wakeCommentId: sourceCommentId, wakeCommentIds: [sourceCommentId] };
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: userId, requestedAt: new Date(Date.now() - 20_000), idempotencyKey: `question-response:${cardId}`,
        payload: { ...wakeContext, externalChatContinuation: false, _paperclipWakeContext: { ...wakeContext, wakeReason: "issue_commented", source: "issue.interaction.respond" } } });
    }
    if (input.cardLeftPending && cardId) {
      // The card asks about the second message and is still open when the run ends.
      await db.update(issueThreadInteractions).set({ sourceCommentId: steerId ?? openingId }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
    }
    if (input.cardClosed && cardId) {
      // The card asks about the second message, and is closed with no answer.
      // A dismissed card stays pending, with its dismissal recorded (issue-thread-interactions.ts).
      await db.update(issueThreadInteractions).set(input.cardClosed === "dismissed"
        ? { sourceCommentId: steerId ?? openingId, dismissedAt: new Date(Date.now() - 10_000), dismissedByUserId: userId }
        : { status: input.cardClosed, sourceCommentId: steerId ?? openingId }).where(and(chatCards(chat), eq(issueThreadInteractions.id, cardId)));
    }
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] },
      canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: input.disposition, summary: FINAL,
        completionClaim: { contractRevision: "test", objectiveSatisfied: input.disposition === "done", criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: input.disposition },
    };
    await db.update(heartbeatRuns).set({ status: "succeeded", completionContractId: contractId, finishedAt: new Date() }).where(sourceRun);
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, turnId, serverFingerprint, canonicalSha256,
      schemaStatus: "accepted", resultJson, createdAt: new Date(Date.now() - 5_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    if (input.replay) await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    if (input.ownCard) {
      const cards = await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions).where(chatCards(chat));
      expect(cards).toEqual([{ status: input.cardAnswered ? "answered" : input.cardClosed && input.cardClosed !== "dismissed" ? input.cardClosed : "pending" }]);
    }
    const comments = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, issueId), eq(issueComments.authorAgentId, agentId))).orderBy(asc(issueComments.createdAt));
    const [run] = await db.select().from(heartbeatRuns).where(sourceRun);
    const decision = (run!.resultJson as Record<string, unknown> | null)?.presentationDecision as { reasonCodes?: string[]; chosenSource?: string; commentAction?: string; commentId?: string | null } | undefined;
    // The run's end: the release the wake queue runs (real). With `drain`, the wake queue's whole run-end release: the steered-message release, then the
    // issue's release and the promotion of what waits into the chat's next run.
    const released = input.drain ? await (async () => {
      const release = () => wakeQueue(userId).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true } as never);
      if (input.aroundRelease) await input.aroundRelease({ ...chat, cardId: cardId!, userId, release });
      else await release();
      const [ended] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun);
      return Object.keys((((ended!.resultJson ?? {}) as Record<string, unknown>).steeredWakeReleases ?? {}) as Record<string, unknown>);
    })() : await releaseUncoveredSteeredWakes(db, { companyId, runId });
    const [wakeAfter] = queueId ? await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(chatWakes(chat), eq(agentWakeupRequests.id, queueId))) : [];
    // Whether the person's last message is still owed an answer (a reply of the run's agent that answers it retires it).
    const owed = (await conversationOwedInputs(db, companyId, [issueId])).has(issueId);
    // The person messages the card answer's own wake names (question-response-delivery.ts saves the card's bound message there).
    const [answerWake] = cardId ? await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(and(chatWakes(chat), eq(agentWakeupRequests.idempotencyKey, `question-response:${cardId}`))) : [];
    const answerWakeIds = answerWake ? queuedCommentIdsFromWakePayload(answerWake.payload) : null;
    const openingOwed = openingId ? (await conversationOwedInputs(db, companyId, [issueId], undefined, openingId)).has(issueId) : null;
    // What the chat's queue strip shows (the board's own read): an interaction entry for a waiting card answer, and a message entry per queued message.
    const [chatRow] = await db.select().from(issues).where(chatIssue(chat));
    const strip = (await readBoardQueuedComments({ executor: db, issue: chatRow!, activeRun: null,
      actor: { actorType: "user", actorId: userId, agentId: null, runId: null, agentApiKeyId: null } as never })).entries.map(entry => entry.source?.kind ?? "message");
    const delivered = deliveryId ? await deliveryStatus(chat, deliveryId) : undefined;
    // What the chat will run next: every wake still waiting for it.
    const deferred = (await db.select({ key: agentWakeupRequests.idempotencyKey, status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(chatWakes(chat)).orderBy(asc(agentWakeupRequests.createdAt)))
      .filter(wake => wake.status === "deferred_issue_execution" || wake.status === "queued").map(wake => wake.key);
    // Runs the chat has besides this one (queued by the drain, or later).
    const otherRuns = (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(chatRuns(chat), ne(heartbeatRuns.id, runId)))).length;
    const [ended] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun);
    const holds = (((ended!.resultJson ?? {}) as Record<string, unknown>).cardHolds ?? {}) as Record<string, { cardId: string; settled?: Record<string, unknown> }>;
    return { runId, agentId, otherRuns, holds, cardId, companyId, issueId, userId, queueId, deferred, openingOwed, strip, answerWakeIds, decisionAction: decision?.commentAction, decisionCommentId: decision?.commentId, owed, deliveryStatus: delivered,
      released, wakeStatus: wakeAfter?.status, steerId, openingId, bodies: comments.map(comment => comment.body),
      reasons: decision?.reasonCodes ?? [], chosenSource: decision?.chosenSource,
      chat: (await db.select({ status: issues.status, state: issues.conversationState }).from(issues).where(chatIssue(chat)))[0] };
  }

  it("a promoted chat wake never takes another company's session with the same task key", async () => {
    const chat = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "unread" });
    const other = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "unread" });
    const owner = { companyId: other.companyId, agentId: other.agentId, adapterType: "paperclip_runner" };
    const promote = async ({ companyId, agentId, issueId, userId, runId, queueId }: typeof chat) => {
      await wakeQueue(userId).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true } as never);
      const rows = await db.select({ session: heartbeatRuns.sessionIdBefore }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.wakeupRequestId, queueId!),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      ));
      expect(rows).toHaveLength(1);
      return rows[0]!.session;
    };
    // The only saved session belongs to the other company. Then give that agent its own matching task as well.
    await db.insert(agentTaskSessions).values({ ...owner, taskKey: chat.issueId, sessionDisplayId: "other-company" });
    expect(await promote(chat)).toBeNull();
    await db.insert(agentTaskSessions).values({ ...owner, taskKey: other.issueId, sessionDisplayId: "own-task" });
    expect(await promote(other)).toBe("own-task");
  }, 60_000);

  it("control: a finished turn with no card of its own puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "done", ownCard: false });
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it.each(["1", "TRUE", " on "])("recovers the final text beside a yielded run's own card with setting %j", async (setting) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, setting });
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it("a run that makes its own pending card and ends done still puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "done", ownCard: true });
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it("control: a steered message answered by a final, with no card, posts both replies", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: false, steered: true });
    expect(settled.bodies).toEqual(["I started on the move.", FINAL]);
  }, 60_000);

  it("a steered message THEN the run's own card: both replies are posted, the card stays the action", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, steered: true });
    expect(settled.bodies).toEqual(["I started on the move.", FINAL]);
  }, 60_000);

  it.each(["", "0", "false"])("leaves the response with the card with setting %j", async (setting) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, setting });
    expect(settled.bodies).toEqual([]);
    expect(settled.reasons).toContain("interaction_owns_conversation_response");
  }, 60_000);

  it("a turn parked at its own card posts the commentary prose written before the card, once, beside the card", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, replay: true });
    expect(settled.bodies).toEqual([COMMENTARY]);
    expect(settled.chat).toMatchObject({ state: "waiting" });
    // The run's response is settled: its decision owes no comment (a "create" with no comment would keep the agent awake for the presentation drain, and so never let it sleep).
    expect(settled.decisionAction).toBe("none");
    expect(settled.decisionCommentId).toBeNull();
  }, 60_000);

  it("the prose beside the card is display only: it does not retire the question the turn was asked, as a card-only turn does not", async () => {
    const withProse = await chatRun({ disposition: "yielded", ownCard: true, parked: true });
    const cardOnly = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: [] });
    expect(withProse.bodies).toEqual([COMMENTARY]);
    expect(cardOnly.owed).toBe(true);
    expect(withProse.owed).toBe(true);
  }, 60_000);

  it("the prose beside the card is no completion report: a queued completion report for the run is not marked delivered by it", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, delivery: true });
    expect(settled.bodies).toEqual([COMMENTARY]);
    expect(settled.deliveryStatus).toBe("queued");
  }, 60_000);

  it("the prose beside the card does not stand for an earlier completion report: no later report is skipped as already reported by it", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), conversationId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Report", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: conversationId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "person",
      conversationState: "waiting", conversationSessionGeneration: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", contextSnapshot: { issueId: conversationId } });
    const result: Record<string, string> = {};
    for (const [label, clientRequestId] of [["display", `native-prose-before-card:${runId}:turn`], ["reply", null]] as const) {
      const [task] = await db.insert(issues).values({ companyId, title: `Task ${label}`, status: "done", identifier: `RPT-${label === "display" ? 1 : 2}`, completedAt: new Date(Date.now() - 120_000) }).returning();
      await db.insert(chatTaskHandoffs).values({ taskId: task!.id, companyId, conversationId, agentId, sessionGeneration: 1 });
      const [delivery] = await db.insert(chatCompletionDeliveries).values({ companyId, taskId: task!.id, statusVersion: 1, status: "pending" }).returning();
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: label === "display" ? 1 : 2, eventType: "chat_handoff.completed_read", stream: "system", level: "info",
        payload: { taskId: task!.id, statusVersion: 1 }, createdAt: new Date(Date.now() - 60_000) });
      await db.insert(issueComments).values({ companyId, issueId: conversationId, authorAgentId: agentId, authorType: "agent", createdByRunId: runId, body: `The work is finished: RPT-${label === "display" ? 1 : 2}.`,
        ...(clientRequestId ? { clientRequestId } : {}), createdAt: new Date(Date.now() - 30_000) });
      await settleReportedChatCompletions(db, { companyId, conversationId, agentId });
      result[label] = await deliveryStatus({ companyId, agentId, issueId: conversationId }, delivery!.id);
    }
    // Control: an ordinary reply that links the task still reports it. The display prose reports nothing.
    expect(result).toEqual({ display: "pending", reply: "delivered" });
  }, 60_000);

  it("a message acknowledged into the turn but never read by the model is not answered by prose written before it: no prose is posted and its wake is released", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "unread" });
    expect(settled.bodies).toEqual([]);
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.owed).toBe(true);
  }, 60_000);

  it("a message the model read before it wrote the prose: the prose is shown beside the card, and the message is still not covered by it (its wake is released)", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read" });
    expect(settled.bodies).toEqual([COMMENTARY]);
    // This turn admitted the steer. Neither it nor the unanswered opening is covered by commentary.
    expect(settled.released).toEqual([settled.openingId, settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.owed).toBe(true);
  }, 60_000);

  it("a turn whose final answered the opening before a second message entered, then made the card that message asks for, answered during the turn: the card's answer is the chat's one next run", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, cardAnswered: true, finalThenSteer: "before" });
    expect(settled.bodies).toEqual([OPENING_ANSWER]);
    // Two person messages and one card answer: two runs. The final answered the opening; the card takes up the second message.
    expect(settled.deferred).toEqual([`question-response:${settled.cardId}`]);
    expect(settled.openingOwed).toBe(false);
    // Nothing comes back into the chat's queue strip as "Queued for next run": only the card's answer waits.
    expect(settled.strip).toEqual(["interaction"]);
    // And no message goes twice: the answer's wake names only the message its card was bound to, as the answer saved it, never the opening.
    expect(settled.answerWakeIds).toEqual([settled.steerId]);
  }, 60_000);

  it("control: the same final written after the second message entered does not answer the opening, which stays actionable; the card still takes up the message", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, cardAnswered: true, finalThenSteer: "after" });
    expect(settled.openingOwed).toBe(true);
    expect(settled.deferred).toEqual([`question-response:${settled.cardId}`, `conversation-comment:${settled.openingId}`]);
  }, 60_000);

  it("a second message acknowledged while the model made the card, and entering the turn only after it, is not taken up by that card: it goes back to its wake", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, cardAnswered: true, finalThenSteer: "before", steerEnteredAfterCard: true });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.deferred).toEqual([`conversation-comment:${settled.steerId}`, `question-response:${settled.cardId}`]);
  }, 60_000);

  it("a card whose receipt names no tool call (made before calls were recorded) takes up nothing: the message goes back to its wake", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, cardAnswered: true, finalThenSteer: "before", cardCallUnrecorded: true });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.deferred).toEqual([`conversation-comment:${settled.steerId}`, `question-response:${settled.cardId}`]);
  }, 60_000);

  // The turn's own card is still waiting when the run ends, and it took the second message up (the model read the message, then asked). Serving runs
  // nothing until the person answers; neither may this: the message waits on the card, not in a wake.
  it("a card of the turn's own still waiting at the run's end holds the message it took up: the whole run-end release and drain start no run and leave nothing waiting", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    expect(settled.released).toEqual([]);
    expect(personWakes(settled.deferred)).toEqual([]);
    expect(settled.otherRuns).toBe(0);
    expect(settled.wakeStatus).toBe("cancelled");
    expect(settled.strip).toEqual([]);
    expect(Object.entries(settled.holds).map(([id, hold]) => [id, hold.cardId, hold.settled ?? null])).toEqual([[settled.steerId, settled.cardId, null]]);
  }, 60_000);

  it("a parked turn with no final: its own waiting card holds both the opening and the message it took up, and the chat waits on the card", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", parkedCardRecorded: true, drain: true });
    expect(settled.released).toEqual([]);
    expect(personWakes(settled.deferred)).toEqual([]);
    expect(settled.otherRuns).toBe(0);
    expect(Object.keys(settled.holds).sort()).toEqual([settled.openingId, settled.steerId].sort());
    expect(settled.chat).toEqual({ status: "in_review", state: "waiting" });
  }, 60_000);

  /** Waiting wakes other than the run's own status notice to the owner (native-status:<decision>:notify-owner), which the turn makes either way. */
  const personWakes = (keys: Array<string | null>) => keys.filter(key => !key?.startsWith("native-status:"));

  /** The person closes the card with no answer, through the service's real close path (each one's own transaction). */
  async function closeUnanswered(settled: Awaited<ReturnType<typeof chatRun>>, how: "dismiss" | "cancel" | "skip" | "withdraw") {
    const service = issueThreadInteractionService(db);
    const issue = { id: settled.issueId, companyId: settled.companyId, status: "in_review" };
    const person = { userId: settled.userId };
    if (how === "dismiss") await service.dismissInteraction(issue, settled.cardId!, person);
    if (how === "cancel") await service.cancelQuestions(issue, settled.cardId!, {}, person);
    if (how === "skip") await service.skipInteraction(issue, settled.cardId!, {}, person);
    if (how === "withdraw") await service.withdrawInteraction(issue, settled.cardId!, {}, person);
  }
  async function wakesFor(chat: Chat, commentId: string) {
    return (await db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(chatWakes(chat)))
      .filter(wake => wake.status === "deferred_issue_execution" && queuedCommentIdsFromWakePayload(wake.payload).includes(commentId)).length;
  }

  it.each(["dismiss", "cancel", "skip", "withdraw"] as const)("the held message comes back exactly once when the person closes the card unanswered (%s), in that close's own transaction", async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    await closeUnanswered(settled, how);
    expect(await wakesFor(settled, settled.steerId!)).toBe(1);
    const [wake] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.id, settled.queueId!)));
    expect(wake?.status).toBe("deferred_issue_execution");
    // Read again (another close of the chat, a later run's end): nothing more comes back.
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, cardId: settled.cardId! })).toEqual([]);
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, issueId: settled.issueId })).toEqual([]);
    expect(await wakesFor(settled, settled.steerId!)).toBe(1);
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    const result = run!.resultJson as Record<string, Record<string, { restored?: string }>>;
    // The settlement has its own record: the run's held input, as the run recorded it when it ended, is never rewritten.
    expect(result.cardHoldSettlements![settled.steerId!]?.restored).toBe(settled.queueId);
    // The message is owed again: the release is recorded, as for a run that gave it back at its end.
    expect(Object.keys(result.steeredWakeReleases ?? {})).toEqual([settled.steerId]);
  }, 60_000);

  it.each(["cancel", "skip", "withdraw"] as const)("a parked turn's held opening and message both come back once when the card is closed unanswered (%s), on one wake", async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", parkedCardRecorded: true, drain: true });
    await closeUnanswered(settled, how);
    expect(await successorsOf(settled)).toEqual({ successors: 1, opening: 1, steer: 1, inOrder: true, outcomeWakes: 0, outcomeInputs: 0, freshSession: false });
  }, 60_000);

  it("a parked turn's held opening and message both come back once when the card is dismissed, on one wake", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", parkedCardRecorded: true, drain: true });
    await closeUnanswered(settled, "dismiss");
    expect(await successorsOf(settled)).toEqual({ successors: 1, opening: 1, steer: 1, inOrder: true, outcomeWakes: 0, outcomeInputs: 0, freshSession: false });
    expect(await wakesFor(settled, settled.openingId!)).toBe(1);
    expect(await wakesFor(settled, settled.steerId!)).toBe(1);
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, issueId: settled.issueId })).toEqual([]);
    expect(await wakesFor(settled, settled.openingId!)).toBe(1);
  }, 60_000);

  it("the held message is not given back when the person answers the card: the answer's own wake is the one next run, and it names the message", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    // The answer, as question-response-delivery.ts saves it: the card answered, and its deferred wake bound to the card's message.
    await db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: settled.userId, resolvedAt: new Date(),
      result: { version: 1, answers: [{ questionId: "q1", optionIds: ["yes"] }] } }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    const wakeContext = { issueId: settled.issueId, taskId: settled.issueId, interactionId: settled.cardId, interactionKind: "ask_user_questions", interactionStatus: "answered",
      mutation: "interaction", sourceCommentId: settled.steerId, sourceRunId: settled.runId, wakeCommentId: settled.steerId, wakeCommentIds: [settled.steerId] };
    await db.insert(agentWakeupRequests).values({ companyId: settled.companyId, agentId: settled.agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: settled.userId, idempotencyKey: `question-response:${settled.cardId}`,
      payload: { ...wakeContext, externalChatContinuation: false, _paperclipWakeContext: { ...wakeContext, wakeReason: "issue_commented", source: "issue.interaction.respond" } } });
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, cardId: settled.cardId! })).toEqual([]);
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, issueId: settled.issueId })).toEqual([]);
    const [wake] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.id, settled.queueId!)));
    expect(wake?.status).toBe("cancelled");
    expect(await wakesFor(settled, settled.steerId!)).toBe(1);
    const waiting = (await db.select({ key: agentWakeupRequests.idempotencyKey, status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(chatWakes(settled))).filter(row => row.status === "deferred_issue_execution").map(row => row.key);
    expect(waiting).toEqual([`question-response:${settled.cardId}`]);
  }, 60_000);

  it.each(["an archived chat", "a new session"] as const)("a held message is not given back into %s when its card closes later", async change => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    await db.update(issues).set(change === "an archived chat" ? { hiddenAt: new Date() } : { conversationSessionGeneration: 2 }).where(chatIssue(settled));
    await db.update(issueThreadInteractions).set({ dismissedAt: new Date(), dismissedByUserId: settled.userId }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, cardId: settled.cardId! })).toEqual([]);
    expect(await wakesFor(settled, settled.steerId!)).toBe(0);
  }, 60_000);

  it("a held message that a later reply has answered is not given back when its card closes", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    // A later run of the chat that received the message replied to it.
    const [later] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId, runtimeMode: "native",
      status: "succeeded", responsibleUserId: settled.userId, contextSnapshot: { issueId: settled.issueId, conversationSessionGeneration: 1, wakeCommentId: settled.steerId } }).returning();
    await db.insert(issueComments).values({ companyId: settled.companyId, issueId: settled.issueId, authorAgentId: settled.agentId, authorType: "agent",
      createdByRunId: later!.id, body: "Blue it is: I noted the color." });
    await closeUnanswered(settled, "dismiss");
    expect(await wakesFor(settled, settled.steerId!)).toBe(0);
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    expect((run!.resultJson as Record<string, Record<string, { skipped?: string }>>).cardHoldSettlements![settled.steerId!]?.skipped).toBe("not_owed");
  }, 60_000);

  it("a person who dismisses the card while the run's end decides: the end waits for the dismissal, finds the card closed, and gives the message back once", async () => {
    let racedEnd: Promise<unknown> | null = null;
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true,
      aroundRelease: async chat => {
        // The dismissal has written the card's row and is still open; the run's end starts and must wait for it.
        let resume!: () => void;
        const paused = new Promise<void>(done => { resume = done; });
        let written!: () => void;
        const cardWritten = new Promise<void>(done => { written = done; });
        const dismissal = issueThreadInteractionService(db).dismissInteraction({ id: chat.issueId, companyId: chat.companyId }, chat.cardId, { userId: chat.userId },
          async () => { written(); await paused; return null; });
        await cardWritten;
        racedEnd = chat.release();
        // Wait until the run's end is blocked on the card's row lock (a condition, not a fixed delay).
        for (;;) {
          const [waiting] = await db.execute(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock' and datname = current_database()`) as unknown as Array<{ n: number }>;
          if (waiting!.n > 0) break;
          await new Promise(done => setImmediate(done));
        }
        resume();
        await dismissal;
        await racedEnd;
      } });
    expect(racedEnd).not.toBeNull();
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.holds).toEqual({});
    // One delivery: the message's own wake, which the drain started as the chat's next run.
    expect(settled.otherRuns).toBe(1);
    expect(await wakesFor(settled, settled.steerId!)).toBe(0);
  }, 60_000);

  /**
   * The person answers the turn's own card (the card bound to the second message, the opening still owed) while the run's end decides, on two real
   * connections. `first` holds its locks and is paused by a test-only barrier: "answer" at its first write after the card (the respond route's delivery
   * row, the headless answer's activity row), "release" at its write of the hold (it has the run and the card). The other side then starts and waits;
   * the barrier lifts. Returns how each side ended and what the chat then has.
   */
  async function crossTheRunEnd(how: "respond" | "approve", first: "answer" | "release") {
    const tag = randomUUID().replace(/-/g, "").slice(0, 12);
    const key = Number.parseInt(tag.slice(0, 7), 16);
    let outcome: { answer: PromiseSettledResult<unknown>; release: PromiseSettledResult<unknown> } | null = null;
    const blocked = async (advisory: boolean) => {
      for (;;) {
        const [row] = await db.execute(sql`select count(*)::int as n from pg_locks where not granted and (locktype = 'advisory') = ${advisory}`) as unknown as Array<{ n: number }>;
        if (row!.n > 0) return;
        await new Promise(done => setImmediate(done));
      }
    };
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true,
      aroundRelease: async chat => {
        await db.insert(companyMemberships).values({ companyId: chat.companyId, principalId: chat.userId, principalType: "user", status: "active", membershipRole: "owner" });
        await db.update(companies).set({ defaultResponsibleUserId: chat.userId }).where(eq(companies.id, chat.companyId));
        const table = first === "release" ? "heartbeat_runs" : how === "respond" ? "issue_question_response_deliveries" : "activity_log";
        const when = first === "release"
          ? `new.company_id = '${chat.companyId}' and new.result_json ? 'cardHolds' and not coalesce(old.result_json ? 'cardHolds', false)`
          : `new.company_id = '${chat.companyId}'`;
        const holder = await db.$client.reserve();
        await holder`select pg_advisory_lock(${key})`;
        await db.execute(sql.raw(`create function hold_${tag}() returns trigger language plpgsql as $$ begin perform pg_advisory_lock(${key}); perform pg_advisory_unlock(${key}); return new; end $$;
          create trigger hold_${tag} before ${first === "release" ? "update" : "insert"} on ${table} for each row when (${when}) execute function hold_${tag}()`));
        const app = express();
        app.use(express.json(), (req, _res, next) => {
          (req as unknown as { actor: unknown }).actor = { type: "board", userId: chat.userId, companyIds: [chat.companyId], source: "session", isInstanceAdmin: true };
          next();
        });
        app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), errorHandler);
        const answer = () => how === "respond"
          ? issueThreadInteractionService(db).answerQuestions({ id: chat.issueId, companyId: chat.companyId, status: "in_review" }, chat.cardId,
            { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: chat.userId })
          : request(app).post(`/api/issues/${chat.issueId}/approve`).send({ interactionId: chat.cardId, answer: "Yes, move it." })
            .then(response => { if (response.status !== 200) throw new Error(`HTTP ${response.status}: ${JSON.stringify(response.body)}`); return response.body; });
        try {
          let answered: Promise<unknown>, ended: Promise<unknown>;
          if (first === "answer") {
            answered = answer();
            await blocked(true);
            ended = chat.release();
            await blocked(false);
          } else {
            ended = chat.release();
            await blocked(true);
            answered = answer();
            await blocked(false);
          }
          await holder`select pg_advisory_unlock(${key})`;
          const [a, r] = await Promise.allSettled([answered, ended]);
          outcome = { answer: a, release: r };
        } finally {
          holder.release();
          await db.execute(sql.raw(`drop trigger hold_${tag} on ${table}; drop function hold_${tag}()`));
        }
      } });
    const delivery = questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) });
    // The delivery worker's turn: the respond route always queues the answer's delivery; the headless answer does when the card holds input.
    await delivery.deliver(settled.cardId!).catch(() => null);
    const errors = [outcome!.answer, outcome!.release].flatMap(result => result.status === "rejected" ? [String((result.reason as Error)?.message ?? result.reason)] : []);
    return { settled, errors, successors: await successorsOf(settled) };
  }

  it.each([["respond", "answer"], ["respond", "release"], ["approve", "answer"], ["approve", "release"]] as const)(
    "the person answers (%s) while the run's end decides, %s first: both commit, and each message keeps one owner", async (how, first) => {
    const { settled, errors, successors } = await crossTheRunEnd(how, first);
    expect(errors).toEqual([]);
    // The opening, which the card was not bound to, has exactly one owner: its own wake or run, or the answer's that carries it.
    const all = await db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const runs = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), ne(heartbeatRuns.id, settled.runId)));
    const names = (ids: unknown, carried: unknown) => queuedCommentIdsFromRunContext({ wakeCommentIds: ids }).includes(settled.openingId!)
      || (Array.isArray(carried) && carried.includes(settled.openingId!));
    const owning = [
      ...all.filter(wake => ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.runId)
        .filter(wake => { const payload = (wake.payload ?? {}) as Record<string, unknown>; const context = (payload._paperclipWakeContext ?? {}) as Record<string, unknown>;
          return names(context.wakeCommentIds, payload.carriedQuestionCommentIds ?? context.carriedQuestionCommentIds); }),
      ...runs.filter(row => { const context = (row.contextSnapshot ?? {}) as Record<string, unknown>;
        return names(context.wakeCommentIds ?? (context.wakeCommentId ? [context.wakeCommentId] : []), context.carriedQuestionCommentIds); }),
    ];
    expect(owning.length).toBe(1);
    // The second message is the answer's: never presented again.
    expect(successors.steer).toBe(0);
  }, 60_000);

  // The rig's sequence: the opening's turn takes the second message in, writes a progress note, makes the card the message asks for, and ends with
  // the card waiting. Serving runs nothing until the answer, then one run.
  it("the rig's turn: opening, second message read, a progress note, the card left waiting: no run until the answer, then only the answer's run", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    expect(settled.released).toEqual([]);
    expect(personWakes(settled.deferred)).toEqual([]);
    expect(settled.otherRuns).toBe(0);
    expect(Object.keys(settled.holds).sort()).toEqual([settled.openingId, settled.steerId].sort());
    // The person answers: the answer's wake is the only one, and it names the second message; nothing held comes back.
    await db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: settled.userId, resolvedAt: new Date(),
      result: { version: 1, answers: [{ questionId: "q1", optionIds: ["yes"] }] } }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, issueId: settled.issueId })).toEqual([]);
    expect(await wakesFor(settled, settled.openingId!)).toBe(0);
    expect(await wakesFor(settled, settled.steerId!)).toBe(0);
  }, 60_000);

  it("control: the run's own card in another issue, bound to the message, takes nothing up: the message goes back to its wake", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true,
      aroundRelease: async chat => {
        const [other] = await db.insert(issues).values({ companyId: chat.companyId, title: "Elsewhere", status: "todo" }).returning();
        await db.update(issueThreadInteractions).set({ issueId: other!.id }).where(and(chatCards(chat), eq(issueThreadInteractions.id, chat.cardId)));
        await chat.release();
      } });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.holds).toEqual({});
    expect(settled.otherRuns).toBe(1);
  }, 60_000);

  /** The person answers the card through the real service, and the real delivery makes the answer's wake (twice: a retried delivery). */
  async function answerAndDeliver(settled: Awaited<ReturnType<typeof chatRun>>) {
    // The person is the company's member the agent acts for.
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    // The agent's one run slot is taken, so the answer's run is queued here and not started on a Runner.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    await issueThreadInteractionService(db).answerQuestions({ id: settled.issueId, companyId: settled.companyId, status: "in_review" }, settled.cardId!,
      { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: settled.userId });
    const delivery = questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) });
    await delivery.deliver(settled.cardId!);
    await delivery.deliver(settled.cardId!);
    const [wake] = await db.select().from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.idempotencyKey, `question-response:${settled.cardId}`)));
    const runs = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), ne(heartbeatRuns.id, settled.runId)));
    const context = (runs[0]?.contextSnapshot ?? (wake?.payload as Record<string, unknown> | undefined)?._paperclipWakeContext ?? {}) as Record<string, unknown>;
    // The answer run's prepared wake input: the person messages it presents as new.
    const prepared = await buildPaperclipWakePayload({ db, companyId: settled.companyId, agentId: settled.agentId, runId: runs[0]?.id ?? null, contextSnapshot: context });
    return { wake, runs, context, freshIds: (prepared?.commentIds ?? []) as string[], bodies: ((prepared?.comments ?? []) as Array<{ body?: string }>).map(row => row.body) };
  }

  it("the answer to a waiting card that took the message up is bound to the message but does not present it again as new input", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    const answered = await answerAndDeliver(settled);
    expect(answered.wake).toBeDefined();
    expect(answered.runs.length + (answered.wake!.status === "deferred_issue_execution" ? 1 : 0)).toBe(1);
    expect(answered.context.sourceCommentId).toBe(settled.steerId);
    expect(answered.context.interactionId).toBe(settled.cardId);
    expect(answered.freshIds).not.toContain(settled.steerId);
    expect(answered.bodies).not.toContain("Now ask me one question card about the color.");
    expect(answered.freshIds).not.toContain(settled.openingId);
    expect(await wakesFor(settled, settled.steerId!)).toBe(0);
  }, 60_000);

  // The person answers the card while the turn still works; the run's end finds it answered, so the message is the answer's to carry. The agent is then
  // paused before the answer is delivered: a person's message to a paused agent is saved for when it resumes, and so must the answer be.
  it("an answer given during the turn to a card that took the message up survives a paused agent: its wake is saved, bound to the message", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true,
      aroundRelease: async chat => {
        await db.insert(companyMemberships).values({ companyId: chat.companyId, principalId: chat.userId, principalType: "user", status: "active", membershipRole: "owner" });
        await db.update(companies).set({ defaultResponsibleUserId: chat.userId }).where(eq(companies.id, chat.companyId));
        await issueThreadInteractionService(db).answerQuestions({ id: chat.issueId, companyId: chat.companyId, status: "in_review" }, chat.cardId,
          { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: chat.userId });
        await chat.release();
      } });
    // The run's end gave nothing back: the answered card took the message up.
    expect(settled.released).toEqual([]);
    await db.update(agents).set({ status: "paused" }).where(chatAgent(settled));
    const delivery = questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) });
    await delivery.deliver(settled.cardId!).catch(() => null);
    await delivery.deliver(settled.cardId!).catch(() => null);
    const [wake] = await db.select().from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.idempotencyKey, `question-response:${settled.cardId}`)));
    expect(wake?.status).toBe("deferred_issue_execution");
    const context = ((wake!.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>;
    expect(context.interactionId).toBe(settled.cardId);
    expect(context.sourceCommentId).toBe(settled.steerId);
    // Bound to the message, not presenting it again.
    expect(queuedCommentIdsFromWakePayload(wake!.payload)).toEqual([]);
  }, 60_000);

  // The person answers the card that waited. The answer's wake waits for its own new run (queued, never started), or is saved behind a later run of
  // the chat that is live. The person then pauses the agent through its route, and resumes it. A person's message waiting at a pause is kept for the
  // resume; so must the answer be.
  it.each([["its own new run", false], ["a later live run", true]] as const)("an answer waiting for %s survives a pause and a resume, carrying the opening", async (_shape, later) => {
    const heartbeat = heartbeatService(db);
    const manager = createPluginWorkerManager();
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    /** The agent's Pause or Resume through its route, as the person presses it, and the lifecycle worker's pass. */
    const command = async (settled: { agentId: string; companyId: string; userId: string }, action: "pause" | "resume") => {
      const app = express();
      app.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      app.use("/api", agentRoutes(db), errorHandler);
      const response = await request(app).post(`/api/agents/${settled.agentId}/${action}`).send({});
      expect(response.status).toBe(200);
      await worker.process(settled.agentId);
    };
    const answerWake = async (chat: Chat & { cardId: string | null }) => (await db.select().from(agentWakeupRequests)
      .where(and(chatWakes(chat), eq(agentWakeupRequests.idempotencyKey, `question-response:${chat.cardId}`))))[0];
    closeProcessRunAdmission();
    try {
      const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
      await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
      // A later live run of the chat holds the chat's execution.
      const [owner] = later ? await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId,
        runtimeMode: "native", status: "running", startedAt: new Date(), responsibleUserId: settled.userId,
        contextSnapshot: { issueId: settled.issueId, conversationSessionGeneration: 1 } }).returning() : [];
      if (owner) await db.update(issues).set({ executionRunId: owner.id, executionLockedAt: new Date() }).where(chatIssue(settled));
      await issueThreadInteractionService(db).answerQuestions({ id: settled.issueId, companyId: settled.companyId, status: "in_review" }, settled.cardId!,
        { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: settled.userId });
      const deliver = () => questionResponseDeliveryService(db, { heartbeat }).deliver(settled.cardId!).catch(() => null);
      if (owner) {
        // The live run has a process while the answer is delivered, so the answer waits behind it.
        const child = spawn(process.execPath, ["-e", "process.stdin.resume()"], { stdio: ["pipe", "ignore", "ignore"] });
        const exited = once(child, "exit");
        await once(child, "spawn");
        runningProcesses.set(owner.id, { child, graceSec: 1, processGroupId: null } as never);
        try { await deliver(); } finally { runningProcesses.delete(owner.id); child.stdin!.end(); await exited; }
      } else await deliver();
      const waiting = await answerWake(settled);
      // Saved behind the live run; or its own run, queued and never started.
      expect(waiting?.status).toBe(owner ? "deferred_issue_execution" : "queued");
      expect(Boolean(waiting?.runId)).toBe(!owner);
      // The live run finishes; before its end is released, the person pauses the agent.
      if (owner) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, owner.id)));
      await command(settled, "pause");
      if (owner) await wakeQueue(settled.userId).releaseIssueExecution({ companyId: settled.companyId, runId: owner.id, now: new Date(), suppressImmediateRecovery: true } as never);
      // Resume through the route and the lifecycle worker, then the worker's passes.
      await command(settled, "resume");
      for (let pass = 0; pass < 2; pass += 1) {
        await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
          .where(and(chatWakes(settled), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: settled.companyId });
      }
      // The answer has one owner, its own wake or a run it became, still carrying the opening and the question.
      const wake = await answerWake(settled);
      const runs = (await db.select().from(heartbeatRuns).where(chatRuns(settled)))
        .filter(row => (row.contextSnapshot as Record<string, unknown> | null)?.interactionId === settled.cardId && ["queued", "running"].includes(row.status));
      const waitingWake = wake && ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.runId ? 1 : 0;
      expect(runs.length + waitingWake).toBe(1);
      const context = (runs[0]?.contextSnapshot ?? ((wake!.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext) as Record<string, unknown>;
      expect(context.interactionId).toBe(settled.cardId);
      expect(context.carriedQuestionCommentIds).toEqual([settled.openingId]);
    } finally {
      resetProcessRunAdmissionForTests();
      await worker.stop();
      await manager.stopAll();
    }
  }, 60_000);

  // The Pause route cancels the answer's run in one commit and the run's wake in a later one, while the lifecycle worker finishes the same pause. Here
  // the route is held between its two commits until the worker's pause is complete; its late commit then lands before the resume, or after it.
  it.each(["before", "after"] as const)("an answer is kept when the worker completes the pause between the route's stop of its run and of its wake, which lands %s the resume", async lands => {
    const heartbeat = heartbeatService(db);
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, createPluginWorkerManager()));
    const agentState = async (chat: Chat) => (await db.select({ state: agents.lifecycleState }).from(agents).where(chatAgent(chat)))[0]!.state;
    const answerWake = async (chat: Chat & { cardId: string | null }) => (await db.select().from(agentWakeupRequests)
      .where(and(chatWakes(chat), eq(agentWakeupRequests.idempotencyKey, `question-response:${chat.cardId}`))))[0];
    closeProcessRunAdmission();
    let letRouteGoOn!: () => void;
    const routeMayGoOn = new Promise<void>(resolve => { letRouteGoOn = resolve; });
    try {
      const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
      await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
      await issueThreadInteractionService(db).answerQuestions({ id: settled.issueId, companyId: settled.companyId, status: "in_review" }, settled.cardId!,
        { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: settled.userId });
      await questionResponseDeliveryService(db, { heartbeat }).deliver(settled.cardId!).catch(() => null);
      const waiting = await answerWake(settled);
      expect(waiting?.status).toBe("queued");
      const answerRunId = waiting!.runId!;
      const runStatus = async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, answerRunId))))[0]!.status;

      // The route's own database handle: its first transaction after the run is cancelled waits.
      let routeStopped!: () => void;
      const routeIsBetween = new Promise<void>(resolve => { routeStopped = resolve; });
      const routeDb = new Proxy(db, { get(target, key) {
        if (key === "transaction") return async (...args: Parameters<typeof db.transaction>) => {
          if (await runStatus() === "cancelled") { routeStopped(); await routeMayGoOn; }
          return target.transaction(...args);
        };
        const value = Reflect.get(target, key);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      const app = express();
      app.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      app.use("/api", agentRoutes(routeDb), errorHandler);
      const paused = request(app).post(`/api/agents/${settled.agentId}/pause`).send({}).then(response => response.status);
      await Promise.race([routeIsBetween, paused]);
      // The run is cancelled and its wake is not yet.
      expect(await answerWake(settled)).toMatchObject({ status: "queued", runId: answerRunId });
      await worker.process(settled.agentId);
      expect(await agentState(settled)).toBe("paused");
      if (lands === "before") { letRouteGoOn(); expect(await paused).toBe(200); }
      const resumed = express();
      resumed.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      resumed.use("/api", agentRoutes(db), errorHandler);
      expect((await request(resumed).post(`/api/agents/${settled.agentId}/resume`).send({})).status).toBe(200);
      await worker.process(settled.agentId);
      expect(await agentState(settled)).toBe("ready");
      if (lands === "after") { letRouteGoOn(); expect(await paused).toBe(200); }
      for (let pass = 0; pass < 2; pass += 1) {
        await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
          .where(and(chatWakes(settled), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: settled.companyId });
      }
      const wake = await answerWake(settled);
      const runs = (await db.select().from(heartbeatRuns).where(chatRuns(settled)))
        .filter(row => (row.contextSnapshot as Record<string, unknown> | null)?.interactionId === settled.cardId && ["queued", "running"].includes(row.status));
      const waitingWake = wake && ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.runId ? 1 : 0;
      expect({ owners: runs.length + waitingWake, wake: wake?.status }).toEqual({ owners: 1, wake: runs.length ? "queued" : "deferred_issue_execution" });
      const context = (runs[0]?.contextSnapshot ?? ((wake!.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext) as Record<string, unknown>;
      expect(context.interactionId).toBe(settled.cardId);
      expect(context.carriedQuestionCommentIds).toEqual([settled.openingId]);
    } finally {
      letRouteGoOn();
      resetProcessRunAdmissionForTests();
      await worker.stop();
    }
  }, 60_000);

  // The answer to a card has a run of its own, which waits in line: the agent's one place is taken. The person pauses the agent and stops that run
  // themselves. The place is free again when the agent is resumed, and nothing keeps a start back. What the Pause stopped goes on then; what the
  // person stopped does not. Stop ends the run in one commit and the run's wake in a later one, and the lifecycle worker can pass between them.
  it.each(["without any Pause (control)", "before the Pause, and the worker passes after each press", "during the Pause, and the worker passes before the answer's wake is cancelled",
    "during the Pause, and the worker passes after the answer's wake is cancelled", "after the Pause has finished"] as const)(
    "an answer whose waiting run the person stopped does not start by itself at Resume: Stop %s", async pressed => {
    const heartbeat = heartbeatService(db);
    const manager = createPluginWorkerManager();
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    const during = pressed.startsWith("during"), between = pressed.includes("before the answer's wake");
    let letPauseGoOn!: () => void, letStopGoOn!: () => void;
    const pauseMayGoOn = new Promise<void>(resolve => { letPauseGoOn = resolve; }), stopMayGoOn = new Promise<void>(resolve => { letStopGoOn = resolve; });
    try {
      const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
      await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
      const [other] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", startedAt: new Date(), responsibleUserId: settled.userId }).returning();
      /** A route's own database handle: its first transaction in which `waits` holds is kept back. */
      const heldDb = (waits: () => Promise<boolean>, goOn: Promise<void>) => {
        let reached!: () => void;
        const here = new Promise<void>(resolve => { reached = resolve; });
        return { here, db: new Proxy(db, { get(target, key) {
          if (key === "transaction") return async (...args: Parameters<typeof db.transaction>) => { if (await waits()) { reached(); await goOn; } return target.transaction(...args); };
          const value = Reflect.get(target, key);
          return typeof value === "function" ? value.bind(target) : value;
        } }) as typeof db };
      };
      const press = async (on: typeof db, path: string) => {
        const app = express();
        app.use(express.json(), (req, _res, next) => {
          (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
          next();
        });
        app.use("/api", agentRoutes(on), errorHandler);
        return (await request(app).post(`/api/${path}`).send({})).status;
      };
      const answerWake = async () => (await db.select().from(agentWakeupRequests)
        .where(and(chatWakes(settled), eq(agentWakeupRequests.idempotencyKey, `question-response:${settled.cardId}`))))[0]!;
      const agent = async () => (await db.select().from(agents).where(chatAgent(settled)))[0]!;
      await issueThreadInteractionService(db).answerQuestions({ id: settled.issueId, companyId: settled.companyId, status: "in_review" }, settled.cardId!,
        { answers: [{ questionId: "q1", optionIds: ["yes"] }] }, { userId: settled.userId });
      await questionResponseDeliveryService(db, { heartbeat }).deliver(settled.cardId!).catch(() => null);
      const answerRunId = (await answerWake()).runId!;
      const answerRun = async () => (await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, answerRunId))))[0]!;
      expect([(await answerWake()).status, (await answerRun()).status, (await answerRun()).startedAt], "it waits in line").toEqual(["queued", "queued", null]);
      const stopPath = `heartbeat-runs/${answerRunId}/cancel`;

      /** The one place is free again. Starts are on all the time: only the Pause keeps the agent's runs back from here on. */
      const placeIsFree = () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, settled.companyId), eq(heartbeatRuns.id, other!.id)));

      if (pressed.startsWith("without")) { expect(await press(db, stopPath)).toBe(200); await placeIsFree(); }
      else if (pressed.startsWith("before")) {
        expect(await press(db, stopPath)).toBe(200);
        await worker.process(settled.agentId);
        expect(await press(db, `agents/${settled.agentId}/pause`)).toBe(200);
        await placeIsFree(); await worker.process(settled.agentId);
        expect((await agent()).lifecycleState).toBe("paused");
      }
      else {
        const pauseRoute = heldDb(async () => during && (await agent()).pausedAt !== null && (await answerRun()).status === "queued", pauseMayGoOn);
        const paused = press(pauseRoute.db, `agents/${settled.agentId}/pause`);
        if (during) {
          await Promise.race([pauseRoute.here, paused]);
          expect((await answerRun()).status, "the Pause is written, and has not stopped the run yet").toBe("queued");
          await placeIsFree();
          const stopRoute = heldDb(async () => between && (await answerRun()).status === "cancelled" && (await answerWake()).status === "queued", stopMayGoOn);
          const stopped = press(stopRoute.db, stopPath);
          if (between) {
            await Promise.race([stopRoute.here, stopped]);
            expect([(await answerRun()).status, (await answerWake()).status], "between the two halves of the Stop").toEqual(["cancelled", "queued"]);
            await worker.process(settled.agentId);
            letStopGoOn();
          }
          expect(await stopped).toBe(200);
          if (!between) {
            expect([(await answerRun()).status, (await answerWake()).status], "the whole Stop").toEqual(["cancelled", "cancelled"]);
            await worker.process(settled.agentId);
          }
          letPauseGoOn();
        }
        expect(await paused).toBe(200);
        if (!during) { await placeIsFree(); await worker.process(settled.agentId); expect(await press(db, stopPath)).toBeLessThan(300); }
        expect((await agent()).lifecycleState).toBe("paused");
      }
      if (!pressed.startsWith("without")) {
        expect(await press(db, `agents/${settled.agentId}/resume`)).toBe(200);
        await worker.process(settled.agentId);
        expect((await agent()).lifecycleState).toBe("ready");
      }
      const again = async () => (await db.select().from(heartbeatRuns).where(chatRuns(settled)))
        .filter(row => row.id !== answerRunId && (row.contextSnapshot as Record<string, unknown> | null)?.interactionId === settled.cardId);
      for (let pass = 0; pass < 12 && !(await again()).length; pass += 1) {
        await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
          .where(and(chatWakes(settled), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: settled.companyId });
        await heartbeat.resumeQueuedRuns();
        await new Promise(resolve => setTimeout(resolve, 250));
      }
      const wake = await answerWake(), runs = await again();
      await vi.waitFor(async () => expect((await again()).filter(run => ["queued", "running"].includes(run.status))).toEqual([]), { timeout: 20_000, interval: 250 }).catch(() => undefined);
      const seen = JSON.stringify({ wake: [wake.status, wake.payload?.executionWait], runs: (await again()).map(run => [run.status, run.startedAt, run.errorCode]), stopped: (await answerRun()).resultJson });
      // What is left of the answer: a request that says it waits, though the agent works again, or none.
      process.stdout.write(`LEFT ${pressed}: startedAgain=${runs.length} request=${wake.status}
`);
      expect(runs.length, `the stopped answer starts by itself: ${seen}`).toBe(0);
    } finally {
      letStopGoOn(); letPauseGoOn();
      await worker.stop();
      await manager.stopAll();
    }
  }, 90_000);

  it("control: the answer to a card that did not take the message up (it entered after the card's tool call) still presents the message", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, steerEnteredAfterCard: true });
    expect(settled.released).toEqual([settled.steerId]);
    const answered = await answerAndDeliver(settled);
    // The message is still new input: on its own wake, or on a run that took it.
    const presented = await wakesFor(settled, settled.steerId!) === 1
      || answered.runs.some(row => queuedCommentIdsFromRunContext(row.contextSnapshot).includes(settled.steerId!))
      || queuedCommentIdsFromWakePayload(answered.wake?.payload).includes(settled.steerId!);
    expect(presented).toBe(true);
  }, 60_000);

  /**
   * The person closes the waiting card over HTTP, through the real route: a question declined through the headless API, or
   * cancelled or withdrawn on the issue. With `laterWakeFails`, the database refuses the route's later interaction wake (as
   * a failed insert after the close commits would). Returns every owner the chat then has for its next run.
   */
  async function closeOverHttp(settled: Awaited<ReturnType<typeof chatRun>>, how: "reject" | "cancel" | "withdraw", laterWakeFails = false) {
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    // The agent's one run slot is taken, so a wake made here is queued and not started on a Runner.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const trigger = `refuse_${randomUUID().replace(/-/g, "")}`;
    if (laterWakeFails) {
      await db.execute(sql.raw(`create function ${trigger}() returns trigger language plpgsql as $$ begin raise exception 'refused for the test'; end $$;
        create trigger ${trigger} before insert on agent_wakeup_requests for each row when (new.idempotency_key like 'interaction:%' and new.company_id = '${settled.companyId}')
        execute function ${trigger}()`));
    }
    try {
      const app = express();
      app.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      app.use("/api", how === "reject" ? headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never)
        : issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
      const response = how === "reject"
        ? await request(app).post(`/api/issues/${settled.issueId}/reject`).send({ interactionId: settled.cardId })
        : await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({});
      expect(response.status).toBe(200);
    } finally {
      if (laterWakeFails) await db.execute(sql.raw(`drop trigger ${trigger} on agent_wakeup_requests; drop function ${trigger}()`));
    }
    const all = await db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const runs = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), ne(heartbeatRuns.id, settled.runId)));
    const waiting = all.filter(wake => ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.runId && !wake.idempotencyKey?.startsWith("native-status:"));
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    const hold = ((run!.resultJson as Record<string, Record<string, { restored?: string; covered?: string }>>).cardHoldSettlements ?? {})[settled.steerId!];
    return { owners: runs.length + waiting.length, steerWakes: await wakesFor(settled, settled.steerId!), hold };
  }

  it.each(["reject", "cancel", "withdraw"] as const)("the person closes the waiting card over HTTP (%s): the held message comes back in the close's own transaction, as the one owner", async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    const closed = await closeOverHttp(settled, how);
    expect(closed.owners).toBe(1);
    expect(closed.steerWakes).toBe(1);
    expect(closed.hold?.restored).toBe(settled.queueId);
  }, 60_000);

  it.each(["reject", "cancel", "withdraw"] as const)("the route's later interaction wake fails after the close (%s): the held message still has its one owner", async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, drain: true });
    const closed = await closeOverHttp(settled, how, true);
    expect(closed.owners).toBe(1);
    expect(closed.steerWakes).toBe(1);
    expect(await releaseUncoveredSteeredWakes(db, { companyId: settled.companyId, runId: settled.runId })).toEqual([]);
  }, 60_000);

  async function holdsOf(settled: Awaited<ReturnType<typeof chatRun>>) {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    return ((run!.resultJson ?? {}) as { cardHolds?: Record<string, { covers?: boolean; settled?: Record<string, unknown> }> }).cardHolds ?? {};
  }
  async function settlementsOf(settled: Awaited<ReturnType<typeof chatRun>>) {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    return ((run!.resultJson ?? {}) as { cardHoldSettlements?: Record<string, Record<string, unknown>> }).cardHoldSettlements ?? {};
  }

  // A card retires only the input it is bound to (its source message). The rig's turn: the opening, a progress note, the second message read, and the card
  // that message asks for (bound to it), left waiting. Read before any reply of the answer's run.
  it("the rig's turn answered: the answer's run is the one successor, and it carries the opening the card was not bound to, without presenting it again", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    expect(settled.otherRuns).toBe(0);
    const answered = await answerAndDeliver(settled);
    expect(answered.runs.length + (answered.wake!.status === "deferred_issue_execution" ? 1 : 0)).toBe(1);
    expect(answered.context.sourceCommentId).toBe(settled.steerId);
    // The opening is input that run received (the model read it in the same session), not new input again: the rig's card is not asked again.
    expect(answered.context.carriedQuestionCommentIds).toEqual([settled.openingId]);
    expect(answered.freshIds).not.toContain(settled.openingId);
    expect(answered.freshIds).not.toContain(settled.steerId);
    expect(await wakesFor(settled, settled.openingId!)).toBe(0);
    expect((await conversationOwedInputs(db, settled.companyId, [settled.issueId], undefined, settled.openingId!)).has(settled.issueId)).toBe(true);
    const settlements = await settlementsOf(settled);
    expect(settlements[settled.openingId!]?.carried).toBe(`question-response:${settled.cardId}`);
    expect(settlements[settled.steerId!]?.covered).toBe(`question-response:${settled.cardId}`);
  }, 60_000);

  // The run's result as it was when the run ended is its record: a later close or answer adds its own record and changes no entry.
  it.each(["answer", "dismiss", "cancel"] as const)("a later %s of the card leaves the ended run's record of held input as it was", async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    const [ended] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    const before = structuredClone(ended!.resultJson) as Record<string, unknown>;
    if (how === "answer") await answerAndDeliver(settled);
    else await closeUnanswered(settled, how);
    const [after] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, settled.runId)));
    const now = after!.resultJson as Record<string, unknown>;
    for (const [key, value] of Object.entries(before)) {
      // Each key the run ended with keeps every entry it had, unchanged (a record such as the releases may gain entries).
      if (value && typeof value === "object" && !Array.isArray(value)) expect(now[key]).toMatchObject(value as Record<string, unknown>);
      else expect(now[key]).toEqual(value);
    }
    expect(now.cardHolds).toEqual(before.cardHolds);
    expect(Object.keys(await settlementsOf(settled)).sort()).toEqual([settled.openingId, settled.steerId].sort());
  }, 60_000);

  /** The person answers the waiting card through the headless API's one-line answer (POST /issues/:id/approve), as the CLI and the SDK do. */
  async function approveOverHttp(settled: Awaited<ReturnType<typeof chatRun>>) {
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), errorHandler);
    const response = await request(app).post(`/api/issues/${settled.issueId}/approve`).send({ interactionId: settled.cardId, answer: "Yes, move it." });
    expect(response.status).toBe(200);
    // The delivery worker's turn (twice: a retried delivery).
    const delivery = questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) });
    await delivery.deliver(settled.cardId!);
    await delivery.deliver(settled.cardId!);
  }

  it("the rig's turn answered through the headless API: the same one successor, carrying the opening the card was not bound to", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await approveOverHttp(settled);
    const all = await db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const waiting = all.filter(wake => ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.idempotencyKey?.startsWith("native-status:"));
    // One successor: the answer's own wake, which carries the opening and presents neither message.
    expect(waiting.map(wake => wake.idempotencyKey)).toEqual([`question-response:${settled.cardId}`]);
    const payload = waiting[0]!.payload as Record<string, unknown>;
    expect(payload.carriedQuestionCommentIds).toEqual([settled.openingId]);
    expect(queuedCommentIdsFromWakePayload(payload)).toEqual([]);
    expect(Object.keys(await settlementsOf(settled)).sort()).toEqual([settled.openingId, settled.steerId].sort());
  }, 60_000);

  /**
   * The answer's run, carrying the opening (the rig's turn answered), replies. With `thirdMessage`, the person's third message is steered into that
   * run first and the run's final answers only it. Returns whether the opening is still owed after the reply.
   */
  async function answerRunReplies(thirdMessage: boolean) {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    const answered = await answerAndDeliver(settled);
    expect(answered.context.carriedQuestionCommentIds).toEqual([settled.openingId]);
    const owedOpening = async () => (await conversationOwedInputs(db, settled.companyId, [settled.issueId], undefined, settled.openingId!)).has(settled.issueId);
    expect(await owedOpening()).toBe(true);
    const turnId = randomUUID();
    const [third] = thirdMessage ? await db.insert(issueComments).values({ companyId: settled.companyId, issueId: settled.issueId, authorUserId: settled.userId,
      authorType: "user", body: "Also, what about the shed?", createdAt: new Date(Date.now() + 1_000) }).returning() : [];
    const [run] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId, runtimeMode: "native",
      status: "succeeded", responsibleUserId: settled.userId, wakeupRequestId: answered.wake!.id, contextSnapshot: answered.context,
      resultJson: third ? { queuedSteeringAcknowledgements: { [third.id]: { status: "acknowledged", turnId, acknowledgedAt: new Date(Date.now() + 2_000).toISOString() } } } : {} })
      .returning();
    const [reply] = await db.insert(issueComments).values({ companyId: settled.companyId, issueId: settled.issueId, authorAgentId: settled.agentId, authorType: "agent",
      createdByRunId: run!.id, body: third ? "The shed can wait until May." : "Billing it is.", createdAt: new Date(Date.now() + 3_000) }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { ...(run!.resultJson ?? {}), presentationDecision: { commentId: reply!.id, chosenSource: "final_agent_message" } } })
      .where(and(chatRuns(settled), eq(heartbeatRuns.id, run!.id)));
    return owedOpening();
  }

  it("the answer's run that carries the opening answers only a third message steered into it: the opening is still owed", async () => {
    expect(await answerRunReplies(true)).toBe(true);
  }, 60_000);

  it("control: the answer's run that carries the opening replies with no other message: the reply answers the opening", async () => {
    expect(await answerRunReplies(false)).toBe(false);
  }, 60_000);

  // The answer's run fails before its first turn (the model refuses it), and the person presses Retry. The Retry offers and carries what that run owed:
  // the message its card was bound to, and the opening it carried, each only while still owed.
  it.each([["the person's Retry", false], ["the model Retry's eligibility", true]] as const)("%s of a failed answer run owes the message its card took up and the opening it carried", async (_how, unstopped) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    const answered = await answerAndDeliver(settled);
    expect(answered.context.carriedQuestionCommentIds).toEqual([settled.openingId]);
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId, runtimeMode: "native",
      status: "failed", errorCode: "native_provider_model_rejected", responsibleUserId: settled.userId, finishedAt: new Date(),
      contextSnapshot: { ...answered.context, issueId: settled.issueId, conversationSessionGeneration: 1 } }).returning();
    const owed = await personRetryOwedQuestionIds(db, { companyId: settled.companyId, issueId: settled.issueId, agentId: settled.agentId, sourceRunId: failed!.id,
      userId: settled.userId, ...(unstopped ? { unstopped: true } : {}) });
    expect(owed).toEqual([settled.openingId, settled.steerId]);
  }, 60_000);

  it("control: the answer to a card bound to the opening carries nothing besides it", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, parkedCardRecorded: true, drain: true });
    const answered = await answerAndDeliver(settled);
    expect(answered.context.sourceCommentId).toBe(settled.openingId);
    expect(answered.context.carriedQuestionCommentIds ?? []).toEqual([]);
  }, 60_000);

  /** The person accepts or rejects the turn's own confirmation over HTTP: the issue route, or the headless API's reject. */
  async function decideOverHttp(settled: Awaited<ReturnType<typeof chatRun>>, how: "accept" | "reject" | "headless reject") {
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", how === "headless reject" ? headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never)
      : issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    const response = how === "headless reject"
      ? await request(app).post(`/api/issues/${settled.issueId}/reject`).send({ interactionId: settled.cardId })
      : await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({});
    expect(response.status).toBe(200);
    return successorsOf(settled);
  }

  /** The chat's successors once a card closed: each run or waiting wake for it (not the turn's own status notice), and how many of them present each message. */
  async function successorsOf(settled: Awaited<ReturnType<typeof chatRun>>) {
    const all = await db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const runs = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), ne(heartbeatRuns.id, settled.runId)));
    const waiting = all.filter(wake => ["deferred_issue_execution", "queued"].includes(wake.status) && !wake.runId && !wake.idempotencyKey?.startsWith("native-status:"));
    const presented = [...runs.map(row => queuedCommentIdsFromRunContext(row.contextSnapshot)), ...waiting.map(wake => queuedCommentIdsFromWakePayload(wake.payload))];
    const presentedIn = (id: string | null) => presented.filter(ids => id && ids.includes(id)).length;
    const outcome = all.filter(wake => wake.idempotencyKey?.startsWith("interaction:"));
    const payloadOf = (wake: typeof all[number]) => (wake.payload ?? {}) as Record<string, unknown>;
    const contextOf = (wake: typeof all[number]) => (payloadOf(wake)._paperclipWakeContext ?? {}) as Record<string, unknown>;
    // The person's messages come back in the order the person sent them.
    const inOrder = presented.every(ids => !settled.openingId || !settled.steerId || !ids.includes(settled.steerId)
      || ids.indexOf(settled.openingId) < ids.indexOf(settled.steerId));
    return { successors: runs.length + waiting.length, opening: presentedIn(settled.openingId), steer: presentedIn(settled.steerId), inOrder,
      outcomeWakes: outcome.length,
      // The decision's own wake carries only the decision: no person message, presented or carried.
      outcomeInputs: outcome.flatMap(wake => [...queuedCommentIdsFromWakePayload(wake.payload),
        ...((payloadOf(wake).carriedQuestionCommentIds ?? contextOf(wake).carriedQuestionCommentIds ?? []) as string[])]).length,
      // Every successor runs on the chat's kept session.
      freshSession: [...runs.map(row => (row.contextSnapshot ?? {}) as Record<string, unknown>), ...waiting.map(contextOf)].some(context => context.forceFreshSession === true) };
  }

  // An accept-only confirmation of the turn's own: made by the authority it is bound to no message ("unbound"); a report run's is bound to the last one.
  it.each([["reject", true], ["reject", false], ["headless reject", true], ["headless reject", false]] as const)(
    "a rejected accept-only confirmation is no answer (%s, unbound %s): it held both messages while it waited, and each comes back once when it is rejected", async (how, unbound) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true,
      cardKind: "request_confirmation", cardPolicy: "wake_assignee_on_accept", cardUnbound: unbound });
    expect(settled.otherRuns).toBe(0);
    expect(Object.keys(settled.holds).sort()).toEqual([settled.openingId, settled.steerId].sort());
    // One successor, which presents each message once; the rejection makes no wake of its own.
    const decided = await decideOverHttp(settled, how);
    expect(decided).toEqual({ successors: 1, opening: 1, steer: 1, inOrder: true, outcomeWakes: 0, outcomeInputs: 0, freshSession: false });
    expect(await restoreHeldOnClosedCards(db, { companyId: settled.companyId, issueId: settled.issueId })).toEqual([]);
  }, 60_000);

  it("an accepted confirmation retires nothing it held: both messages come back once on one wake, and the acceptance keeps its own wake (two runs)", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true,
      cardKind: "request_confirmation", cardPolicy: "wake_assignee_on_accept", cardUnbound: true });
    const decided = await decideOverHttp(settled, "accept");
    expect(decided).toEqual({ successors: 2, opening: 1, steer: 1, inOrder: true, outcomeWakes: 1, outcomeInputs: 0, freshSession: false });
  }, 60_000);

  // A person cancels or withdraws the card over HTTP while a later run of the chat holds the chat's execution: live, or queued for a third message
  // and not yet started. The serving release woke the agent with the card's own close (its id, kind and 'cancelled' status, bound to its message),
  // which the native run presents as the typed close. The held messages come back on one wake, waiting behind the later run: that wake carries the
  // same close, and so does the run it becomes when the later run ends, so the agent gets it once, with the messages.
  it.each([["cancel", "the person", "live"], ["withdraw", "the person", "live"], ["withdraw", "another member", "live"],
    ["cancel", "the person", "queued for a third message"], ["withdraw", "the person", "queued for a third message"],
    ["withdraw", "another member", "queued for a third message"]] as const)(
    "the held messages come back with the card's typed close when it is closed over HTTP (%s by %s, the later run %s)", async (how, by, later) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    const actorUserId = by === "the person" ? settled.userId : `user-${randomUUID()}`;
    if (actorUserId !== settled.userId) await db.insert(authUsers).values({ id: actorUserId, name: "Other", email: `${actorUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    for (const principalId of new Set([settled.userId, actorUserId])) {
      await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId, principalType: "user", status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    // A later run of the chat holds the chat's execution: live, or queued for the person's third message, which the person sends over HTTP while
    // the card is still pending (another run of the agent is live, so it queues).
    const queued = later !== "live";
    const [running] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, runtimeMode: "native", status: "running",
      startedAt: new Date(), responsibleUserId: settled.userId, ...(queued ? { invocationSource: "on_demand" } : { nativeIssueId: settled.issueId,
        contextSnapshot: { issueId: settled.issueId, conversationSessionGeneration: 1 } }) }).returning();
    if (!queued) await db.update(issues).set({ executionRunId: running!.id, executionLockedAt: new Date() }).where(chatIssue(settled));
    const THIRD = "Separate note about water.";
    if (queued) {
      const owner = express();
      owner.use(express.json(), (req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
        next();
      });
      owner.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
      await request(owner).post(`/api/issues/${settled.issueId}/comments`).send({ body: THIRD, clientRequestId: randomUUID() }).expect(201);
    }
    const [live] = queued ? await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.status, "queued")))
      : [running];
    expect((live!.contextSnapshot as Record<string, unknown> | null)?.issueId).toBe(settled.issueId);
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: actorUserId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    const response = await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({});
    expect(response.status).toBe(200);
    const all = await db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const restored = all.filter(wake => wake.status === "deferred_issue_execution" && queuedCommentIdsFromWakePayload(wake.payload).includes(settled.openingId!));
    expect(restored.length).toBe(1);
    const context = ((restored[0]!.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>;
    expect({ interactionId: context.interactionId, interactionKind: context.interactionKind, interactionStatus: context.interactionStatus, sourceCommentId: context.sourceCommentId })
      .toEqual({ interactionId: settled.cardId, interactionKind: "ask_user_questions", interactionStatus: "cancelled", sourceCommentId: settled.steerId });
    // No second wake beside it for the close.
    expect(all.filter(wake => wake.idempotencyKey?.startsWith("interaction:")).length).toBe(0);
    // The later run (the queued one starts first) ends and its execution is released: the wake becomes the next run, with the messages and the close.
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, live!.id)));
    await wakeQueue(settled.userId).releaseIssueExecution({ companyId: settled.companyId, runId: live!.id, now: new Date(), suppressImmediateRecovery: true } as never);
    const promotedRuns = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.status, "queued")));
    expect(promotedRuns.map(row => row.wakeupRequestId)).toEqual([restored[0]!.id]);
    const promoted = promotedRuns[0]!;
    const ran = (promoted.contextSnapshot ?? {}) as Record<string, unknown>;
    expect({ interactionId: ran.interactionId, interactionKind: ran.interactionKind, interactionStatus: ran.interactionStatus, sourceCommentId: ran.sourceCommentId })
      .toEqual({ interactionId: settled.cardId, interactionKind: "ask_user_questions", interactionStatus: "cancelled", sourceCommentId: settled.steerId });
    expect(ran.wakeCommentIds).toEqual(expect.arrayContaining([settled.openingId, settled.steerId]));
    // Once: no other wake or run names the card.
    const named = (value: unknown) => ((value ?? {}) as Record<string, unknown>).interactionId === settled.cardId;
    expect((await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(wake => named(wake.payload) || named(((wake.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext)).map(wake => wake.id)).toEqual([restored[0]!.id]);
    expect((await db.select().from(heartbeatRuns).where(chatRuns(settled))).filter(row => named(row.contextSnapshot)).map(row => row.id))
      .toEqual([promoted!.id]);
    // That run's native input, as the run builds it: the close as the serving release gave it (the card, cancelled), once, and each held message
    // once; the third message was its own run's.
    const { companyId, issueId, agentId } = settled;
    const wakePayload = await buildPaperclipWakePayload({ db, companyId, agentId, runId: promoted.id, contextSnapshot: { ...ran, conversationMode: true } });
    const interactionResponses = await materializeNativeInteractionResponses({ db, companyId, issueId, agentId, runId: promoted.id,
      interactionIds: typeof ran.interactionId === "string" ? [ran.interactionId] : [] });
    const [issue] = await db.select().from(issues).where(chatIssue(settled));
    const native = buildNativeExecutionInput({ companyId, agentId, runId: promoted.id, issue: issue!, taskPrompt: "", wakePayload, interactionResponses,
      conversationMode: true, resumedSession: true, provider: "pi_rpc", normalizedSessionId: randomUUID(), runtimeContext: nativeRuntimeContextFixture(),
      workspace: { id: promoted.id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: 1 }) } });
    expect(native.interactionResponses.map(item => [item.interactionId, item.kind, item.response.status]))
      .toEqual([[settled.cardId, "ask_user_questions", "cancelled"]]);
    for (const text of ["Should this move to billing?", "And also check billing."]) expect(native.task.prompt.split(text)).toHaveLength(2);
    expect(native.task.prompt).not.toContain(THIRD);
  }, 60_000);

  // The person cancels or withdraws the card, so the held messages come back on one wake that carries the card's close; then the person discards both
  // messages from the queue, while that wake waits behind a later live run of the chat, or after it has become its own queued run. On the serving
  // release the close had its own wake, which a discard of messages could not touch. The close still reaches the agent once, on a run with no
  // messages; a wake with no close (a skip) is still cancelled with its last message.
  it.each([["cancel", "waiting behind a later live run", "queue"], ["withdraw", "waiting behind a later live run", "queue"],
    ["cancel", "its own queued run", "queue"], ["withdraw", "its own queued run", "queue"], ["skip", "waiting behind a later live run", "queue"],
    ["skip", "its own queued run", "queue"], ["withdraw", "waiting behind a later live run", "comment"], ["skip", "its own queued run", "comment"],
    ["withdraw", "waiting behind a later live run", "comment (no mode)"], ["cancel", "its own queued run", "comment (no mode)"],
    ["withdraw", "waiting behind the third message's live run", "queue"], ["cancel", "waiting behind the third message's live run", "comment (no mode)"],
    ["skip", "waiting behind the third message's live run", "queue"]] as const)(
    "the person discards both returned messages after a %s, the wake %s, through the %s route: a close still reaches the agent once, and a wake with no close is cancelled",
    async (how, shape, route) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    // A later run of the chat is live when the person closes the card: a run of the chat, or the run of a third message the person sent over HTTP.
    const THIRD = "Separate note about water.";
    const third = shape === "waiting behind the third message's live run";
    if (third) {
      // Another run of the agent is live, so the third message's run queues.
      await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
      await request(app).post(`/api/issues/${settled.issueId}/comments`).send({ body: THIRD, clientRequestId: randomUUID() }).expect(201);
    }
    const [queuedThird] = third ? await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.status, "queued"))) : [];
    const [live] = third
      ? await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, queuedThird!.id))).returning()
      : await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId,
        runtimeMode: "native", status: "running", startedAt: new Date(), responsibleUserId: settled.userId,
        contextSnapshot: { issueId: settled.issueId, conversationSessionGeneration: 1 } }).returning();
    await db.update(issues).set({ executionRunId: live!.id, executionLockedAt: new Date() }).where(chatIssue(settled));
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({}).expect(200);
    const [restored] = (await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(settled.openingId!));
    expect(restored?.status).toBe("deferred_issue_execution");
    const release = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, live!.id)));
      await wakeQueue(settled.userId).releaseIssueExecution({ companyId: settled.companyId, runId: live!.id, now: new Date(), suppressImmediateRecovery: true } as never);
    };
    if (shape === "its own queued run") {
      await release();
      expect((await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.wakeupRequestId, restored!.id))))[0]?.status).toBe("queued");
    }
    // The person discards each returned message from the queue, as the board does.
    for (const commentId of [settled.openingId!, settled.steerId!]) {
      const queue = (await request(app).get(`/api/issues/${settled.issueId}/queued-comments`).expect(200)).body as { queueId: string; revision: string;
        entries: Array<{ comment: { id: string } }> };
      expect(queue.queueId).toBe(restored!.id);
      expect(queue.entries.map(entry => entry.comment.id)).toContain(commentId);
      if (route === "queue") {
        await request(app).delete(`/api/issues/${settled.issueId}/queued-comments/${commentId}`).send({ queueId: queue.queueId, revision: queue.revision }).expect(200);
      } else await request(app).delete(`/api/issues/${settled.issueId}/comments/${commentId}${route === "comment" ? "?mode=cancel" : ""}`).send({}).expect(200);
    }
    if (shape !== "its own queued run") await release();
    const [wake] = await db.select().from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.id, restored!.id)));
    const runs = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.wakeupRequestId, restored!.id)));
    if (how === "skip") {
      // No close: the wake and any run it became end with its last message, as before.
      expect(wake?.status).toBe("cancelled");
      expect(runs.filter(row => row.status !== "cancelled")).toEqual([]);
      return;
    }
    expect(wake?.status).not.toBe("cancelled");
    expect(runs.map(row => row.status)).toEqual(["queued"]);
    const ran = (runs[0]!.contextSnapshot ?? {}) as Record<string, unknown>;
    expect({ interactionId: ran.interactionId, interactionStatus: ran.interactionStatus }).toEqual({ interactionId: settled.cardId, interactionStatus: "cancelled" });
    expect(queuedCommentIdsFromRunContext(ran)).toEqual([]);
    const { companyId, issueId, agentId } = settled;
    const wakePayload = await buildPaperclipWakePayload({ db, companyId, agentId, runId: runs[0]!.id, contextSnapshot: { ...ran, conversationMode: true } });
    const interactionResponses = await materializeNativeInteractionResponses({ db, companyId, issueId, agentId, runId: runs[0]!.id,
      interactionIds: [settled.cardId!] });
    const [issue] = await db.select().from(issues).where(chatIssue(settled));
    const native = buildNativeExecutionInput({ companyId, agentId, runId: runs[0]!.id, issue: issue!, taskPrompt: "", wakePayload, interactionResponses,
      conversationMode: true, resumedSession: true, provider: "pi_rpc", normalizedSessionId: randomUUID(), runtimeContext: nativeRuntimeContextFixture(),
      workspace: { id: runs[0]!.id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
        contract: buildNativeCompletionContract(issue!, { revision: 1 }) } });
    expect(native.interactionResponses.map(item => [item.interactionId, item.response.status])).toEqual([[settled.cardId, "cancelled"]]);
    for (const text of ["Should this move to billing?", "And also check billing.", THIRD]) expect(native.task.prompt).not.toContain(text);
    // No other wake or run names the card.
    const named = (value: unknown) => ((value ?? {}) as Record<string, unknown>).interactionId === settled.cardId;
    expect((await db.select().from(heartbeatRuns).where(chatRuns(settled))).filter(row => named(row.contextSnapshot)).map(row => row.id))
      .toEqual([runs[0]!.id]);
  }, 60_000);

  // The person cancels or withdraws the card while a later run of the chat is live, so the held messages wait behind it on one wake that carries
  // the card's close; then the person sends them now ("Send now, stop this reply"). The live run is stopped and the wake's messages go to a new
  // run. The close must still reach the agent once: on the serving release it had its own wake, which the Send now could not touch, so here it
  // gets its own wake again, behind the messages' run.
  it.each(["cancel", "withdraw", "skip"] as const)("the person sends the returned messages now after a %s: the messages run first, then a close once, and nothing else changes",
    async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    // The later run is live in this process (its finalization is executing), so the Send now stops it. Its process has already exited, so the
    // stop is verified when the messages are sent.
    const exited = spawn(process.execPath, ["-e", ""], { stdio: "ignore" });
    await once(exited, "exit");
    const [live] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId,
      runtimeMode: "native", status: "running", startedAt: new Date(), responsibleUserId: settled.userId, processPid: exited.pid!,
      contextSnapshot: { issueId: settled.issueId, conversationSessionGeneration: 1 } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: settled.companyId, runId: live!.id, issueId: settled.issueId, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await db.update(issues).set({ executionRunId: live!.id, executionLockedAt: new Date() }).where(chatIssue(settled));
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    let failure = "";
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))),
      (err: unknown, req: express.Request, res: express.Response, next: express.NextFunction) => {
        failure = err instanceof Error ? `${err.message} ${err.stack?.split("\n").slice(1, 6).join(" | ")}` : String(err);
        errorHandler(err as never, req, res, next);
      });
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({}).expect(200);
    const [restored] = (await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(settled.openingId!));
    expect(restored?.status).toBe("deferred_issue_execution");
    const queue = (await request(app).get(`/api/issues/${settled.issueId}/queued-comments`).expect(200)).body as { queueId: string; revision: string };
    expect(queue.queueId).toBe(restored!.id);
    const sent = await request(app).post(`/api/issues/${settled.issueId}/queued-comments/interrupt`)
      .send({ queueId: queue.queueId, revision: queue.revision, targetRunId: live!.id });
    expect(sent.status, failure).toBe(200);
    expect((await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, live!.id))))[0]?.status).toBe("cancelled");
    // The run the Send now made takes both messages.
    const made = (await db.select().from(heartbeatRuns).where(chatRuns(settled)))
      .filter(row => row.id !== live!.id && queuedCommentIdsFromRunContext(row.contextSnapshot).includes(settled.openingId!) && row.status !== "cancelled");
    expect(made.length).toBe(1);
    const ran = (made[0]!.contextSnapshot ?? {}) as Record<string, unknown>;
    expect(queuedCommentIdsFromRunContext(ran)).toEqual([settled.openingId, settled.steerId]);
    const { companyId, issueId, agentId } = settled;
    const nativeOf = async (runId: string, context: Record<string, unknown>) => {
      const wakePayload = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { ...context, conversationMode: true } });
      const interactionResponses = await materializeNativeInteractionResponses({ db, companyId, issueId, agentId, runId,
        interactionIds: typeof context.interactionId === "string" ? [context.interactionId] : [] });
      const [issue] = await db.select().from(issues).where(chatIssue(settled));
      return buildNativeExecutionInput({ companyId, agentId, runId, issue: issue!, taskPrompt: "", wakePayload, interactionResponses,
        conversationMode: true, resumedSession: true, provider: "pi_rpc", normalizedSessionId: randomUUID(), runtimeContext: nativeRuntimeContextFixture(),
        workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
          contract: buildNativeCompletionContract(issue!, { revision: 1 }) } });
    };
    // A replay of the Send now adds nothing: the returned wake is taken, and the close's key holds.
    await heartbeatService(db).resumeQueuedCommentInterrupt(settled.companyId, restored!.id, { retryCleanup: true });
    expect((await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(row => row.idempotencyKey === `interaction:${settled.cardId}:cancelled`).length).toBe(how === "skip" ? 0 : 1);
    expect((await db.select().from(heartbeatRuns).where(chatRuns(settled)))
      .filter(row => queuedCommentIdsFromRunContext(row.contextSnapshot).includes(settled.openingId!)).length).toBe(1);
    const messages = await nativeOf(made[0]!.id, ran);
    expect(messages.interactionResponses).toEqual([]);
    for (const text of ["Should this move to billing?", "And also check billing."]) expect(messages.task.prompt.split(text)).toHaveLength(2);
    // The messages' run ends; the run after it, if any, is the close's own, which presents the card, cancelled, once and no message.
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, made[0]!.id)));
    await wakeQueue(settled.userId).releaseIssueExecution({ companyId, runId: made[0]!.id, now: new Date(), suppressImmediateRecovery: true } as never);
    const named = (value: unknown) => ((value ?? {}) as Record<string, unknown>).interactionId === settled.cardId;
    const closes = (await db.select().from(heartbeatRuns).where(chatRuns(settled))).filter(row => named(row.contextSnapshot));
    if (how === "skip") { expect(closes).toEqual([]); return; }
    expect(closes.map(row => row.status)).toEqual(["queued"]);
    const closeRun = closes[0]!;
    expect(queuedCommentIdsFromRunContext(closeRun.contextSnapshot)).toEqual([]);
    const close = await nativeOf(closeRun.id, (closeRun.contextSnapshot ?? {}) as Record<string, unknown>);
    expect(close.interactionResponses.map(item => [item.interactionId, item.response.status])).toEqual([[settled.cardId, "cancelled"]]);
    for (const text of ["Should this move to billing?", "And also check billing."]) expect(close.task.prompt).not.toContain(text);
  }, 60_000);

  // No run of the chat is live when the person cancels or withdraws the card: the held messages come back on a wake that waits for the deferred
  // work pass, carrying the close. Before that pass, the person discards both messages. The wake keeps the close alone, and the pass that starts
  // waiting work when nothing holds the chat must still start it: the close reaches the agent once.
  it.each(["cancel", "withdraw"] as const)(
    "the person discards both returned messages after a %s before the waiting wake starts, with no run live: the close still reaches the agent once",
    async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({}).expect(200);
    const [restored] = (await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(settled.openingId!));
    expect(restored?.status).toBe("deferred_issue_execution");
    const [issueBefore] = await db.select().from(issues).where(chatIssue(settled));
    expect(issueBefore?.executionRunId).toBeNull();
    for (const commentId of [settled.openingId!, settled.steerId!]) {
      const queue = (await request(app).get(`/api/issues/${settled.issueId}/queued-comments`).expect(200)).body as { queueId: string; revision: string };
      expect(queue.queueId).toBe(restored!.id);
      await request(app).delete(`/api/issues/${settled.issueId}/queued-comments/${commentId}`).send({ queueId: queue.queueId, revision: queue.revision }).expect(200);
    }
    const [kept] = await db.select().from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.id, restored!.id)));
    expect([kept?.status, queuedCommentIdsFromWakePayload(kept!.payload)]).toEqual(["deferred_issue_execution", []]);
    // The deferred work pass, as the worker runs it once the wake has waited.
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` }).where(and(chatWakes(settled), eq(agentWakeupRequests.id, restored!.id)));
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: settled.companyId });
    const named = (value: unknown) => ((value ?? {}) as Record<string, unknown>).interactionId === settled.cardId;
    const closes = (await db.select().from(heartbeatRuns).where(chatRuns(settled))).filter(row => named(row.contextSnapshot));
    // The wake's own run, made and started by that pass, with the card's close and no message.
    expect(closes.map(row => [["queued", "running"].includes(row.status), row.wakeupRequestId])).toEqual([[true, restored!.id]]);
    expect(queuedCommentIdsFromRunContext(closes[0]!.contextSnapshot)).toEqual([]);
    const responses = await materializeNativeInteractionResponses({ db, companyId: settled.companyId, issueId: settled.issueId, runId: closes[0]!.id,
      agentId: settled.agentId, interactionIds: [settled.cardId!] });
    expect(responses.map(item => [item.interactionId, item.response.status])).toEqual([[settled.cardId, "cancelled"]]);
  }, 60_000);

  // The person dismisses the card while it still waits (another tab can still cancel or withdraw it): the held messages come back on the
  // dismissal's own wake, which carries no close (a dismissal has none). Then the person cancels or withdraws it. That close gives nothing back
  // (nothing is left held), so the agent's wake for it is the close's own: an earlier restoration must not stand in for it.
  it.each([["cancel", false], ["withdraw", false], ["cancel", true], ["withdraw", true]] as const)(
    "the person dismisses the waiting card, then the card is closed by a %s (a later run live: %s): the messages come back once, and the close reaches the agent once",
    async (how, laterLive) => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    if (laterLive) {
      // A later run of the chat holds it, so what comes back waits behind that run.
      const [later] = await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, nativeIssueId: settled.issueId,
        status: "running", invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId: settled.issueId } }).returning();
      await db.update(issues).set({ executionRunId: later!.id, executionLockedAt: new Date() }).where(chatIssue(settled));
    }
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/dismiss`).send({}).expect(200);
    const wakes = async () => db.select().from(agentWakeupRequests).where(chatWakes(settled));
    const carrying = (id: string) => (row: { payload: unknown }) => queuedCommentIdsFromWakePayload(row.payload).includes(id);
    expect((await wakes()).filter(carrying(settled.openingId!)).length).toBe(1);
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({}).expect(200);
    const after = await wakes();
    // The messages came back once, on the dismissal's wake.
    expect(after.filter(carrying(settled.openingId!)).length).toBe(1);
    expect(after.filter(carrying(settled.steerId!)).length).toBe(1);
    // The close has one wake of its own, cancelled, as on the serving release, and it carries no message.
    const closes = after.filter(row => {
      const payload = (row.payload ?? {}) as Record<string, unknown>;
      return payload.interactionId === settled.cardId && payload.interactionStatus === "cancelled";
    });
    expect(closes.map(row => queuedCommentIdsFromWakePayload(row.payload))).toEqual([[]]);
    const responses = await materializeNativeInteractionResponses({ db, companyId: settled.companyId, issueId: settled.issueId, runId: randomUUID(),
      agentId: settled.agentId, interactionIds: [settled.cardId!] });
    expect(responses.map(item => [item.interactionId, item.response.status])).toEqual([[settled.cardId, "cancelled"]]);
  }, 60_000);

  // The person sends a third message over HTTP and its run is live when they cancel or withdraw the card, so the held messages wait behind it on
  // one wake that carries the card's close; then the person stops that run. The Stop (returnQueuedStopInput, which both Stop routes use) gives the
  // person's waiting messages back to them, as it does today. The close is not one of them: on the serving release it had its own wake, which the
  // Stop left, requested by the person after the third message. Here it gets that wake.
  it.each(["cancel", "withdraw", "skip"] as const)("the person stops the third message's run after a %s: the messages go back to the person, and a close still reaches the agent once",
    async how => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read", progressNote: true, parkedCardRecorded: true, drain: true });
    await db.update(issueThreadInteractions).set({ continuationPolicy: "wake_assignee" }).where(and(chatCards(settled), eq(issueThreadInteractions.id, settled.cardId!)));
    await db.insert(companyMemberships).values({ companyId: settled.companyId, principalId: settled.userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: settled.userId }).where(eq(companies.id, settled.companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(chatAgent(settled));
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: settled.userId, companyIds: [settled.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${settled.companyId}`))), errorHandler);
    // Another run of the agent is live, so the third message's run queues; then it starts.
    await db.insert(heartbeatRuns).values({ companyId: settled.companyId, agentId: settled.agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    await request(app).post(`/api/issues/${settled.issueId}/comments`).send({ body: "Separate note about water.", clientRequestId: randomUUID() }).expect(201);
    const [queuedThird] = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.status, "queued")));
    const [live] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(and(chatRuns(settled), eq(heartbeatRuns.id, queuedThird!.id))).returning();
    await db.update(issues).set({ executionRunId: live!.id, executionLockedAt: new Date() }).where(chatIssue(settled));
    const [third] = await db.select().from(issueComments).where(and(eq(issueComments.companyId, settled.companyId),
      eq(issueComments.issueId, settled.issueId), eq(issueComments.authorUserId, settled.userId), eq(issueComments.body, "Separate note about water.")));
    await request(app).post(`/api/issues/${settled.issueId}/interactions/${settled.cardId}/${how}`).send({}).expect(200);
    const [restored] = (await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(settled.openingId!));
    expect(restored?.status).toBe("deferred_issue_execution");
    // The person presses Stop on the third message's run: the route records the press on the run, then gives back the queued messages.
    const pressedAt = new Date().toISOString();
    await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: pressedAt, userId: settled.userId } } }).where(and(chatRuns(settled), eq(heartbeatRuns.id, live!.id)));
    await db.transaction(tx => returnQueuedStopInput(tx as never, { id: live!.id, companyId: settled.companyId, agentId: settled.agentId, issueId: settled.issueId },
      { userId: settled.userId, pressedAt }));
    const [stoppedRun] = await db.select().from(heartbeatRuns).where(and(chatRuns(settled), eq(heartbeatRuns.id, live!.id)));
    expect(((stoppedRun!.resultJson ?? {}) as Record<string, Record<string, unknown>>).personStop?.returned).toEqual([settled.openingId, settled.steerId]);
    const [wake] = await db.select().from(agentWakeupRequests).where(and(chatWakes(settled), eq(agentWakeupRequests.id, restored!.id)));
    expect(wake?.status).toBe("cancelled");
    const closeWakes = (await db.select().from(agentWakeupRequests).where(chatWakes(settled)))
      .filter(row => row.idempotencyKey === `interaction:${settled.cardId}:cancelled`);
    if (how === "skip") { expect(closeWakes).toEqual([]); return; }
    // The close's own wake: the person's, requested after the third message, so its run's reply covers that message as the serving release's did.
    expect(closeWakes.map(row => [row.status, row.requestedByActorType, row.requestedByActorId])).toEqual([["deferred_issue_execution", "user", settled.userId]]);
    expect(closeWakes[0]!.createdAt.getTime()).toBeGreaterThanOrEqual(third!.createdAt.getTime());
    // That wake carries the close (the card, cancelled) and no message, so its run is given the card once.
    const context = ((closeWakes[0]!.payload ?? {}) as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>;
    expect({ interactionId: context.interactionId, interactionStatus: context.interactionStatus }).toEqual({ interactionId: settled.cardId, interactionStatus: "cancelled" });
    expect(queuedCommentIdsFromWakePayload(closeWakes[0]!.payload)).toEqual([]);
    const responses = await materializeNativeInteractionResponses({ db, companyId: settled.companyId, issueId: settled.issueId, runId: randomUUID(),
      agentId: settled.agentId, interactionIds: [String(context.interactionId)] });
    expect(responses.map(item => [item.interactionId, item.response.status])).toEqual([[settled.cardId, "cancelled"]]);
  }, 60_000);

  it("control: a message that entered the turn only after the waiting card's tool call is not held: it goes back to its wake and the drain starts its run", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardLeftPending: true, steerEnteredAfterCard: true, drain: true });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.holds).toEqual({});
    expect(settled.otherRuns).toBe(1);
  }, 60_000);

  it.each(["cancelled", "expired", "dismissed"] as const)("control: a card that asks about the second message but is %s does not take it up: the message goes back to its wake", async closed => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, finalThenSteer: "before", cardClosed: closed });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.deferred).toEqual([`conversation-comment:${settled.steerId}`]);
    expect(settled.openingOwed).toBe(false);
  }, 60_000);

  it("control: a second message that the run's own card does not ask about still goes back to its wake", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, cardAnswered: true, finalThenSteer: "before", cardAsksAbout: "opening" });
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.deferred).toEqual([`conversation-comment:${settled.steerId}`, `question-response:${settled.cardId}`]);
    expect(settled.openingOwed).toBe(false);
  }, 60_000);

  it("every commentary item of the parked turn after the person's last message is posted as one comment, in order", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: ["First I read the billing project.", "Then I read the other one."] });
    expect(settled.bodies).toEqual(["First I read the billing project.\n\nThen I read the other one."]);
  }, 60_000);

  it("a parked turn whose model wrote no prose posts nothing", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: [] });
    expect(settled.bodies).toEqual([]);
  }, 60_000);

  it("with the setting off the parked turn's commentary is not posted", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, setting: "0" });
    expect(settled.bodies).toEqual([]);
  }, 60_000);

  it("a run that ends yielded with no card puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: false });
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);
});
