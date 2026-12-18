import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, issues } from "@paperclipai/db";
import { readBoardQueuedComments, steerCommittedQueuedComment } from "../../modules/wake-queue/index.js";
import { createBoardQueuedCommentSteering } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { closeConversationResetHold } from "../../modules/wake-queue/index.js";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { cancelNativeSession, closeHeldNativeTurn, executePaperclipNativeSession, getNativeSessionSteeringState, steerNativeSession } from "./native-session-executor.js";

// A chat's live Pi turn that is working (a tool in flight) when something saved for the NEXT run (a card answer) asks the held turn to close at its next idle. The provider session is the
// process boundary and is recorded here (the Pi driver is its own package); the executor, the database and the run's own bookkeeping are the real code.
describeEmbeddedPostgres("a live held Pi turn that is asked to close at its next idle", () => {
  const environment = nativeRestartFixture();
  const piAgentId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values({ id: piAgentId, companyId: environment.current.companyId, name: "Pi chat agent",
      role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {} });
  });

  async function startLiveTurn(label: string) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, runId, native } = fixture;
    const { companyId } = environment.current;
    await db.update(issues).set({ conversationAgentId: piAgentId, conversationUserId: `person-${label}`, conversationState: "active" }).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "paperclip/agent-default", conversationMode: true },
      task: { identifier: issueId, title: "Pi chat", description: null, prompt: "Hello.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const identity = { companyId, issueId, runId, agentId: piAgentId, sessionId: native.normalizedSessionId };
    const steered: string[] = [];
    const calls: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const session = {
      identity: () => identity,
      capabilities: async () => ({ steering: true, goals: false, threadLineage: false } as never),
      events: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => { await gate; return { done: true as const, value: undefined }; } }) }) as never,
      startTurn: async () => { calls.push("startTurn"); return { turnId: "turn-1" }; },
      steer: async (input: { message: { text: string } }) => { steered.push(input.message.text); },
      interrupt: async () => { calls.push("interrupt"); },
      snapshot: async () => ({ identity, sessionId: identity.sessionId, backendKind: "mock" as const, activeTurnId: "turn-1" }),
      result: async () => { await gate; return null; },
      cancel: () => ({ settled: Promise.resolve() }),
      close: async () => { release(); },
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "pi-fixture", version: "1", capabilities: { steering: true, goals: false, threadLineage: false } as never }),
      openSession: async () => session as never,
    };
    const running = executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend, conversationMode: true })
      .catch((error: unknown) => error);
    return { db, runId, issueId, steered, calls, running, release: () => release() };
  }

  /** The real state, not the fake's constant answer: the executor has asked the provider to start the turn (so its first-turn admission is over and takes no message saved after this) and reports it live. */
  async function turnIsLive(f: { runId: string; calls: string[] }) {
    await expect.poll(() => f.calls.includes("startTurn"), { timeout: 30_000 }).toBe(true);
    await expect.poll(async () => (await getNativeSessionSteeringState(f.runId)).activeTurnId, { timeout: 30_000 }).toBe("turn-1");
  }

  /** The turn takes steering now (the product's own gate): a drain that finds nothing to send before this would say nothing about the case. */
  async function steeringIsAvailable(f: { runId: string }) {
    await expect.poll(async () => (await getNativeSessionSteeringState(f.runId)).disposition, { timeout: 30_000 }).toBe("available");
  }

  /** The live turn is working, then something saved for the next run (a card answer) asks the held turn to close at its next idle: the real close request, as the answer's route makes it. */
  async function liveWorkingTurnAskedToClose(label: string) {
    const f = await startLiveTurn(label);
    await turnIsLive(f);
    // The answer is saved as a deferred wake of the chat; its route then asks the held turn to close (agent-conversations.ts, after the answer is delivered).
    const interactionId = randomUUID();
    await f.db.update(issues).set({ executionRunId: f.runId }).where(eq(issues.id, f.issueId));
    await f.db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId: environment.current.companyId, agentId: piAgentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "person", idempotencyKey: `question-response:${interactionId}`,
      payload: { issueId: f.issueId, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction",
        _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction",
          wakeReason: "issue_commented", source: "issue.interaction.respond" } } });
    expect(await closeConversationResetHold(f.db, { companyId: environment.current.companyId, issueId: f.issueId })).toBe(false);
    return f;
  }
  const finish = async (f: Awaited<ReturnType<typeof startLiveTurn>>) => {
    await cancelNativeSession(f.runId, "test over").catch(() => undefined);
    f.release();
    await f.running;
  };

  /** A card answered by the person while the live turn works: the full saved answer (interaction, delivery row, the turn's opening events) and its deferred wake. */
  async function saveCardAnswer(f: Awaited<ReturnType<typeof startLiveTurn>>, userId: string) {
    const { companyId } = environment.current;
    await turnIsLive(f);
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const at = (seconds: number) => new Date(run!.createdAt.getTime() + seconds * 1000);
    const sourceRunId = randomUUID(), questionCommentId = randomUUID(), interactionId = randomUUID();
    await f.db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: piAgentId, status: "succeeded", runtimeMode: "native", nativeIssueId: f.issueId,
      invocationSource: "on_demand", createdAt: at(-600), startedAt: at(-600), finishedAt: at(-540), contextSnapshot: { issueId: f.issueId, taskId: f.issueId } });
    await f.db.insert(issueComments).values({ id: questionCommentId, companyId, issueId: f.issueId, authorType: "agent", authorAgentId: piAgentId, createdByRunId: sourceRunId,
      body: "Which one?", createdAt: at(-550) });
    await f.db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId: f.issueId, kind: "ask_user_questions", status: "answered",
      continuationPolicy: "wake_assignee", sourceCommentId: questionCommentId, sourceRunId, createdByAgentId: piAgentId, resolvedByUserId: userId, resolvedAt: at(2),
      payload: { version: 1, questions: [{ id: "q1", prompt: "Which one?", selectionMode: "single", required: true, options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] },
      result: { version: 1, answers: [{ questionId: "q1", optionIds: ["a"] }] }, createdAt: at(-550), updatedAt: at(2) } as never);
    await f.db.insert(issueQuestionResponseDeliveries).values({ companyId, issueId: f.issueId, interactionId, sourceRunId, correlationId: `question-response:${interactionId}`,
      payloadSha256: "x", status: "fallback_queued", deliveryMode: "wake_fallback" });
    const runnerInstanceId = randomUUID(), sessionId = randomUUID();
    await f.db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId: sessionId }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.update(issues).set({ executionRunId: f.runId }).where(eq(issues.id, f.issueId));
    const prp = (extra: Record<string, unknown>) => ({ prpEvent: { sourceKind: "runner", runId: f.runId, normalizedSessionId: sessionId, turnId: "turn-1", ...extra } });
    await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_001, eventType: "turn.submitted", sourceEventId: `${f.runId}:1`, sourceSeq: 1,
      sourceInstanceId: runnerInstanceId, createdAt: at(1), payload: prp({ payload: { text: "the opening" } }) } as never);
    await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_002, eventType: "turn.started", createdAt: at(1), payload: { prpEvent: { turnId: "turn-1" } } });
    await f.db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId, agentId: piAgentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(2), idempotencyKey: `question-response:${interactionId}`,
      payload: { issueId: f.issueId, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", sourceCommentId: questionCommentId, sourceRunId,
        wakeCommentId: questionCommentId, wakeCommentIds: [questionCommentId], mutation: "interaction",
        _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction",
          sourceCommentId: questionCommentId, sourceRunId, wakeCommentId: questionCommentId, wakeCommentIds: [questionCommentId], wakeReason: "issue_commented", source: "issue.interaction.respond" } } });
    return { companyId, interactionId, at, userId };
  }

  it("takes a message steered in after that request: the turn is working, not closing", async () => {
    const f = await liveWorkingTurnAskedToClose("held-steer");
    try {
      expect(await getNativeSessionSteeringState(f.runId)).toEqual({ disposition: "available", activeTurnId: "turn-1" });
      await expect(steerNativeSession({ runId: f.runId, message: "a message after the answer", correlationId: randomUUID() })).resolves.toEqual({ turnId: "turn-1" });
      expect(f.steered).toEqual(["a message after the answer"]);
    } finally { await finish(f); }
  }, 60_000);

  // The whole path of the person's message, through the real drain (the worker that steers saved messages): the answer waits for its own run, the message is steered into the working turn.
  it.each([["cross-process work ON", "true"], ["cross-process work OFF", "false"]] as const)("the drain steers a message saved after the answer into the working turn, %s", async (_name, flag) => {
    const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = flag;
    const f = await liveWorkingTurnAskedToClose(`held-drain-${flag}`);
    try {
      const { companyId } = environment.current;
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const messageId = randomUUID(), at = new Date(run!.createdAt.getTime() + 1_000);
      await f.db.insert(issueComments).values({ id: messageId, companyId, issueId: f.issueId, authorType: "user", authorUserId: `person-held-drain-${flag}`, body: "a message after the answer", createdAt: at, updatedAt: at });
      await f.db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId, agentId: piAgentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: `person-held-drain-${flag}`, requestedAt: at, idempotencyKey: `conversation-comment:${messageId}`,
        payload: { issueId: f.issueId, commentId: messageId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
      await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_000, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
      const outcome = await steerCommittedQueuedComment(f.db, { companyId, issueId: f.issueId, agentId: piAgentId })
        .then(value => value === undefined ? "none" : "sent", (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
      expect({ outcome, steered: f.steered }).toEqual({ outcome: "sent", steered: [expect.stringContaining("a message after the answer")] });
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before;
      await finish(f);
    }
  }, 60_000);

  // Single-process chat (cross-process work off), a card answered while the NEXT reply is streaming. The answer is a saved wake whose receipt is the card, not a stored comment: steering it into the
  // working turn would let the turn's opening reply be lost behind a final that names the card. It waits for its own turn; a person's message saved behind it still steers.
  it("single-process chat: an answer saved while the reply streams is not steered into it, and the message behind it is", async () => {
    const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "false";
    const f = await startLiveTurn("held-answer-off");
    try {
      const userId = "person-held-answer-off";
      const { companyId, at } = await saveCardAnswer(f, userId);
      // The answer's route asks the held turn to close at its next idle, then the worker looks at what to steer.
      await closeConversationResetHold(f.db, { companyId, issueId: f.issueId });
      await steeringIsAvailable(f);
      const answerOnly = await steerCommittedQueuedComment(f.db, { companyId, issueId: f.issueId, agentId: piAgentId }).then(v => v === undefined ? "none" : "sent", (e: { code?: string }) => `threw:${e.code ?? String(e)}`);
      expect({ answerOnly, steered: f.steered }).toEqual({ answerOnly: "none", steered: [] });
      const messageId = randomUUID();
      await f.db.insert(issueComments).values({ id: messageId, companyId, issueId: f.issueId, authorType: "user", authorUserId: userId, body: "a message behind the answer", createdAt: at(3), updatedAt: at(3) });
      await f.db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId, agentId: piAgentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(3), idempotencyKey: `conversation-comment:${messageId}`,
        payload: { issueId: f.issueId, commentId: messageId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
      await steeringIsAvailable(f);
      const withMessage = await steerCommittedQueuedComment(f.db, { companyId, issueId: f.issueId, agentId: piAgentId }).then(v => v === undefined ? "none" : "sent", (e: { code?: string }) => `threw:${e.code ?? String(e)}`);
      // The state is part of the comparison so that a failure says what the turn reported, not only that nothing was sent.
      expect({ withMessage, steered: f.steered, state: await getNativeSessionSteeringState(f.runId) })
        .toEqual({ withMessage: "sent", steered: [expect.stringContaining("a message behind the answer")], state: { disposition: "available", activeTurnId: "turn-1" } });
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before;
      await finish(f);
    }
  }, 60_000);

  // The provider took the steered message into the turn (its userMessage item started) and the turn then finished on its own question without replying to it. The release gives the message its wake
  // back; the delivery check that runs at promotion must not count the message as delivered by that run, or the restored wake is dropped as empty and the message is never answered.
  it("a steered message the turn took but never replied to is not counted as delivered, and its wake stays", async () => {
    const f = await liveWorkingTurnAskedToClose("held-take-no-reply");
    try {
      const { companyId } = environment.current;
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const messageId = randomUUID(), at = new Date(run!.createdAt.getTime() + 5), wakeId = randomUUID();
      await f.db.insert(issueComments).values({ id: messageId, companyId, issueId: f.issueId, authorType: "user", authorUserId: "person-held-take-no-reply", body: "a message the turn takes", createdAt: at, updatedAt: at });
      await f.db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId: piAgentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "person-held-take-no-reply", requestedAt: at, idempotencyKey: `conversation-comment:${messageId}`,
        payload: { issueId: f.issueId, commentId: messageId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
      await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_000, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
      expect(await steerCommittedQueuedComment(f.db, { companyId, issueId: f.issueId, agentId: piAgentId })).toBeDefined();
      expect(f.steered).toHaveLength(1);
      // The provider's own record that the turn took it, then the turn ends successfully with no reply to it.
      await new Promise(resolve => setTimeout(resolve, 20));
      await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_001, eventType: "item.started", sourceEventId: `${f.runId}:input`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `${f.runId}:input:${messageId}`, payload: { kind: "userMessage" } } } });
      await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
      expect(await releaseUncoveredSteeredWakes(f.db, { companyId, runId: f.runId })).toEqual([messageId]);
      const [wake] = await f.db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
      expect({ status: wake!.status, ids: queuedCommentIdsFromWakePayload(wake!.payload) }).toEqual({ status: "deferred_issue_execution", ids: [messageId] });
      expect([...await deliveredQueuedCommentIds(f.db, { companyId, issueId: f.issueId, agentId: piAgentId, commentIds: [messageId] })]).toEqual([]);
    } finally { await finish(f); }
  }, 60_000);

  // A person's own Steer on the saved answer (the tray's row) is held the same way: the answer goes as the chat's next turn, and the tray does not offer to steer it.
  it("single-process chat: a person's explicit Steer of the saved answer is refused, and the tray does not offer it", async () => {
    const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "false";
    const f = await startLiveTurn("held-answer-manual");
    try {
      const userId = "person-held-answer-manual";
      const { companyId, interactionId } = await saveCardAnswer(f, userId);
      const [issue] = await f.db.select().from(issues).where(eq(issues.id, f.issueId));
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const actor = { actorType: "user" as const, actorId: userId, agentId: null, runId: null, agentApiKeyId: null };
      const queue = await readBoardQueuedComments({ executor: f.db, issue: issue!, activeRun: run! as never, actor });
      expect(queue.entries.map(entry => entry.source?.kind)).toEqual(["interaction"]);
      expect(queue.steeringDisposition).not.toBe("available");
      const outcome = await createBoardQueuedCommentSteering(f.db, { requireQueueHead: true })({ issue: { id: f.issueId, companyId }, actor, commentId: interactionId, queueId: queue.queueId!,
        revision: queue.revision, targetRunId: f.runId }, { userId, source: "local_implicit", keyId: null } as never)
        .then(() => "steered", (error: { code?: string }) => `refused:${error.code ?? String(error)}`);
      expect({ outcome, steered: f.steered }).toEqual({ outcome: expect.stringMatching(/^refused:/), steered: [] });
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before;
      await finish(f);
    }
  }, 60_000);

  // Another agent's message saved while a card answer waits for its own turn: the reply publisher attributes only a person's messages, so it is not steered into the turn that is to close.
  it.each([["cross-process work ON", "true"], ["cross-process work OFF", "false"]] as const)("a peer agent's message saved while a card answer waits is not steered into the turn, %s", async (_name, flag) => {
    const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = flag;
    const f = await startLiveTurn(`held-peer-${flag}`);
    try {
      const userId = `person-held-peer-${flag}`;
      const { companyId, at } = await saveCardAnswer(f, userId);
      const peerId = randomUUID(), messageId = randomUUID();
      await f.db.insert(agents).values({ id: peerId, companyId, name: `Peer ${flag}`, role: "engineer", status: "active", adapterType: "paperclip_runner",
        adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {} });
      await f.db.insert(issueComments).values({ id: messageId, companyId, issueId: f.issueId, authorType: "agent", authorAgentId: peerId, body: "a peer agent's message", createdAt: at(3), updatedAt: at(3) });
      await f.db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId, agentId: piAgentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "agent", requestedByActorId: peerId, requestedAt: at(3), idempotencyKey: `conversation-comment:${messageId}`,
        payload: { issueId: f.issueId, commentId: messageId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
      await f.db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId: piAgentId, seq: 1_003, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
      await closeConversationResetHold(f.db, { companyId, issueId: f.issueId });
      await steeringIsAvailable(f);
      const outcome = await steerCommittedQueuedComment(f.db, { companyId, issueId: f.issueId, agentId: piAgentId })
        .then(v => v === undefined ? "none" : "sent", (e: { code?: string }) => `threw:${e.code ?? String(e)}`);
      expect({ outcome, steered: f.steered }).toEqual({ outcome: "none", steered: [] });
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before;
      await finish(f);
    }
  }, 60_000);

  it("still refuses a message while a close request is being made (the fence of a close that is really under way)", async () => {
    const f = await startLiveTurn("held-closing");
    try {
      await turnIsLive(f);
      // A close that is under way: its fence is up for as long as the request is being made.
      const closing = closeHeldNativeTurn(f.runId);
      await expect(steerNativeSession({ runId: f.runId, message: "too late", correlationId: randomUUID() })).rejects.toMatchObject({ code: "steering_stale_turn" });
      await closing;
    } finally { await finish(f); }
  }, 60_000);
});
