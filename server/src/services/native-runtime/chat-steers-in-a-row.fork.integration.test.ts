import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { steerCommittedQueuedComment } from "../../modules/wake-queue/index.js";
import { unansweredHandedInputs } from "../conversation-owed-input.js";
import { issueService } from "../issues.js";
import { postWorkspaceReadyComment } from "../heartbeat/runtime-services.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { readSteeredChatReplies } from "./native-steered-chat-replies.js";
import { cancelNativeSession, executePaperclipNativeSession, getNativeSessionSteeringState } from "./native-session-executor.js";

// A chat's live Pi turn, opened by ALPHA; KIWI then MANGO are sent in a row while it works.
// The provider session is the process boundary (as native-held-turn-steering.fork.integration.test.ts records it);
// the steering worker, the executor's steer, the acknowledgements, the owed-input reads and the run-end release are the real code.
// After the steers, the run's events are written as Pi's driver writes them: each steered input's userMessage item, then one final
// whose 'answers' names every steered message that entered the turn since the previous final.
describeEmbeddedPostgres("chat messages sent in a row during one live reply", () => {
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
    const userId = `person-${label}`;
    await db.update(issues).set({ conversationAgentId: piAgentId, conversationUserId: userId, conversationState: "active" }).where(eq(issues.id, issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const at = (ms: number) => new Date(run!.createdAt.getTime() + ms);
    const alphaId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId, authorType: "user", authorUserId: userId, body: "reply with ALPHA", createdAt: at(-1_000), updatedAt: at(-1_000) });
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      taskId: issueId, wakeCommentId: alphaId, wakeCommentIds: [alphaId], conversationSessionGeneration: 0 })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "paperclip/agent-default", conversationMode: true },
      task: { identifier: issueId, title: "Pi chat", description: null, prompt: "reply with ALPHA", workMode: "standard" },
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
    await expect.poll(() => calls.includes("startTurn"), { timeout: 30_000 }).toBe(true);
    await expect.poll(async () => (await getNativeSessionSteeringState(runId)).disposition, { timeout: 30_000 }).toBe("available");
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: piAgentId, seq: 1_000, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    const send = async (body: string, ms: number) => {
      const id = randomUUID();
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: userId, body, createdAt: at(ms), updatedAt: at(ms) });
      await db.insert(agentWakeupRequests).values({ id: randomUUID(), companyId, agentId: piAgentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(ms), idempotencyKey: `conversation-comment:${id}`,
        payload: { issueId, commentId: id, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: id, wakeCommentId: id, wakeCommentIds: [id] } } });
      return id;
    };
    const steerNow = () => steerCommittedQueuedComment(db, { companyId, issueId, agentId: piAgentId })
      .then(value => value === undefined ? "none" : "sent", (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
    const finish = async () => { await cancelNativeSession(runId, "test over").catch(() => undefined); release(); await running; };
    return { db, companyId, runId, issueId, alphaId, steered, send, steerNow, finish, at };
  }

  // The run saves these notes itself: about a prepared file, and about a ready workspace. While the turn goes on, they answer nobody.
  it.each([["a file: a reply that names the joined message settles both", "file", "named"], ["a file: a reply that names nobody leaves both owed", "file", "nobody"],
    ["a file: an end with no reply leaves both owed", "file", "none"], ["a workspace: an end with no reply leaves both owed", "workspace", "none"]] as const)(
    "a note of the run's own before a message joins, and the opening is still named to the agent. %s", async (_what, note, answer) => {
    const named = answer === "named";
    const f = await startLiveTurn(`${note}-note-${answer}`);
    try {
      const { companyId, issueId, runId } = f;
      if (note === "file") await issueService(f.db).addComment(issueId, "Prepared Spring.csv for this response.", { agentId: piAgentId, runId },
        { authorizationReason: "paperclip_runner_protocol", metadata: { version: 1, sections: [], attachmentPreparation: { attachmentId: randomUUID() } } });
      else await postWorkspaceReadyComment({ issuesSvc: issueService(f.db), issueId, agentId: piAgentId, runId, runtimeServices: [],
        workspace: { strategy: "git_worktree", branchName: "garden", cwd: "/tmp", worktreePath: null, warnings: [] } as never });
      const kiwiId = await f.send("reply with KIWI", 2_000);
      expect({ kiwi: await f.steerNow(), openingNamed: f.steered.map(text => text.includes("[Paperclip note")) }).toEqual({ kiwi: "sent", openingNamed: [true] });
      const event = (seq: number, eventType: string, itemId: string, payload: Record<string, unknown>) => ({ companyId, runId, agentId: piAgentId, seq, eventType,
        sourceEventId: `${runId}:${seq}`, payload: { prpEvent: { turnId: "turn-1", itemId, payload } } });
      await f.db.insert(heartbeatRunEvents).values([
        event(2_001, "item.started", "turn-1:input:opening", { kind: "userMessage" }),
        event(2_002, "item.started", `turn-1:input:${kiwiId}`, { kind: "userMessage" }),
        ...(answer === "none" ? [] : [event(2_003, "item.completed", "turn-1:m3:b0", { kind: "agentMessage", channel: "final", answers: named ? [kiwiId] : [] })]),
      ]);
      if (answer === "none") await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [reply] = answer === "none" ? [] : await f.db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: piAgentId,
        createdByRunId: runId, body: named ? "ALPHA. KIWI." : "One moment.", createdAt: f.at(10_000) }).returning();
      if (reply) await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        presentationDecision: { chosenSource: "final_agent_message", commentId: reply.id, sourceEventId: `${runId}:2003` } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
      const name = (id: string) => id === f.alphaId ? "ALPHA" : id === kiwiId ? "KIWI" : id;
      expect({ owed: (await unansweredHandedInputs(f.db, companyId, issueId, [f.alphaId, kiwiId])).map(name),
        released: (await releaseUncoveredSteeredWakes(f.db, { companyId, runId })).map(name) })
        .toEqual(named ? { owed: [], released: [] } : { owed: ["ALPHA", "KIWI"], released: ["ALPHA", "KIWI"] });
    } finally { await f.finish(); }
  }, 120_000);

  it.each([["after another turn had completed still leaves the opening open", false], ["whose own turn has completed is the opening's answer", true]] as const)(
    "a prepared file %s when the next message joins", async (_what, ownTurnCompleted) => {
    const f = await startLiveTurn(ownTurnCompleted ? "file-turn-completed" : "file-after-completed-turn");
    try {
      const nextTurn = async () => { for (const [seq, eventType, turnId] of [[1_001, "turn.completed", "earlier-turn"], [1_002, "turn.started", "turn-1"]] as const)
        await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: piAgentId, seq, eventType, payload: { prpEvent: { turnId } } }); };
      if (!ownTurnCompleted) await nextTurn();
      await issueService(f.db).addComment(f.issueId, "Prepared Spring.csv for this response.", { agentId: piAgentId, runId: f.runId },
        { authorizationReason: "paperclip_runner_protocol", metadata: { version: 1, sections: [], attachmentPreparation: { attachmentId: randomUUID() } } });
      if (ownTurnCompleted) await nextTurn();
      await f.send("reply with KIWI", 2_000);
      expect({ kiwi: await f.steerNow(), openingNamed: f.steered.map(text => text.includes("[Paperclip note")) }).toEqual({ kiwi: "sent", openingNamed: [!ownTurnCompleted] });
    } finally { await f.finish(); }
  }, 120_000);

  it("steers both messages into the reply, and one reply that names both leaves nothing owed or released", async () => {
    const f = await startLiveTurn("two-in-a-row");
    try {
      const kiwiId = await f.send("reply with KIWI", 2_000);
      const kiwi = await f.steerNow();
      const mangoId = await f.send("reply with MANGO", 3_000);
      const mango = await f.steerNow();
      const name = (id: string) => id === f.alphaId ? "ALPHA" : id === kiwiId ? "KIWI" : id === mangoId ? "MANGO" : id;
      const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const acks = ((run!.resultJson ?? {}) as { queuedSteeringAcknowledgements?: Record<string, { status?: string; combinedOpeningId?: string }> }).queuedSteeringAcknowledgements ?? {};
      const ackLine: Record<string, unknown> = {};
      for (const [id, ack] of Object.entries(acks)) ackLine[name(id)] = { status: ack.status, combinedOpening: ack.combinedOpeningId ? name(ack.combinedOpeningId) : null };
      const entered = [kiwiId, mangoId].filter(id => acks[id]?.status === "acknowledged");
      // Both steers are sent into the live turn, each with the note that asks for one answer together with the opening.
      expect({ kiwi, mango, sentTo: f.steered.length, combined: f.steered.map(text => text.includes("[Paperclip note")), acks: ackLine })
        .toEqual({ kiwi: "sent", mango: "sent", sentTo: 2, combined: [true, true],
          acks: { KIWI: { status: "acknowledged", combinedOpening: "ALPHA" }, MANGO: { status: "acknowledged", combinedOpening: "ALPHA" } } });
      // What Pi's driver records next: the opening's entry, each steered entry as Pi takes it in, then one final naming every steer it took.
      const { companyId } = f;
      const base = { companyId, runId: f.runId, agentId: piAgentId };
      let seq = 2_000;
      await f.db.insert(heartbeatRunEvents).values({ ...base, seq: ++seq, eventType: "item.started", sourceEventId: `${f.runId}:${seq}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:input:opening", payload: { kind: "userMessage" } } } });
      for (const id of entered) await f.db.insert(heartbeatRunEvents).values({ ...base, seq: ++seq, eventType: "item.started", sourceEventId: `${f.runId}:${seq}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${id}`, payload: { kind: "userMessage" } } } });
      const sourceEventId = `${f.runId}:${++seq}`;
      await f.db.insert(heartbeatRunEvents).values({ ...base, seq, eventType: "item.completed", sourceEventId,
        payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:m3:b0", payload: { kind: "agentMessage", channel: "final", answers: entered } } } });
      const [reply] = await f.db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "agent", authorAgentId: piAgentId,
        createdByRunId: f.runId, body: "ALPHA. KIWI. MANGO.", createdAt: f.at(10_000) }).returning();
      await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id, sourceEventId } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const owed = (await unansweredHandedInputs(f.db, companyId, f.issueId, [f.alphaId, kiwiId, mangoId])).map(name);
      const released = (await releaseUncoveredSteeredWakes(f.db, { companyId, runId: f.runId })).map(name);
      const waiting = (await f.db.select({ payload: agentWakeupRequests.payload, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.companyId, companyId))).filter(wake => wake.status === "deferred_issue_execution"
          && (wake.payload as { issueId?: string }).issueId === f.issueId).map(wake => name(String((wake.payload as { commentId?: string }).commentId)));
      expect({ entered: entered.map(name), owed, released, waiting }).toEqual({ entered: ["KIWI", "MANGO"], owed: [], released: [], waiting: [] });
    } finally { await f.finish(); }
  }, 120_000);
});

// ALPHA opens the first turn; KIWI and MANGO were each steered with the note that asks for a
// combined answer (their ACKs carry combinedOpeningId ALPHA). Pi writes two finals: one after KIWI entered (answers [KIWI]),
// one after MANGO entered (answers [MANGO]). The finalizer's own reader turns them into continuous replies.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("two steered messages answered by two finals in the first turn", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-two-finals-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  it("credits the opening to the first reply that names a steer asking for the combined answer", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID(), sessionId = randomUUID();
    const t0 = new Date(Date.now() - 300_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID(), mangoId = randomUUID();
    for (const [id, body, ms] of [[alphaId, "reply with ALPHA", -200], [kiwiId, "reply with KIWI", 2_000], [mangoId, "reply with MANGO", 3_000]] as const)
      await db.insert(issueComments).values({ id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body, createdAt: at(ms) });
    const contextSnapshot = { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId], conversationSessionGeneration: 0 };
    const acks = { [kiwiId]: { status: "acknowledged", turnId: "turn-1", afterEventSeq: 2, acknowledgedAt: at(2_100).toISOString(), combinedOpeningId: alphaId },
      [mangoId]: { status: "acknowledged", turnId: "turn-1", afterEventSeq: 5, acknowledgedAt: at(3_100).toISOString(), combinedOpeningId: alphaId } };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      nativeSessionId: sessionId, invocationSource: "on_demand", createdAt: t0, startedAt: t0, contextSnapshot,
      resultJson: { queuedSteeringAcknowledgements: acks } });
    const prp = (seq: number, eventType: string, itemId: string | null, payload: Record<string, unknown>) => ({
      schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runId}:${seq}`, sourceKind: "runner", runId,
      normalizedSessionId: sessionId, turnId: "turn-1", eventType, ...(itemId ? { itemId } : {}),
      payload: { ...payload, ...(itemId ? { item: { id: itemId } } : {}) } });
    const row = (seq: number, eventType: string, itemId: string | null, payload: Record<string, unknown>) => ({
      companyId, runId, agentId, seq, eventType, sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 2,
      payload: { prpEvent: prp(seq, eventType, itemId, payload) } });
    const rows = [
      row(1, "turn.started", null, {}),
      row(2, "item.completed", "turn-1:input:opening", { kind: "userMessage" }),
      row(3, "item.completed", `turn-1:input:${kiwiId}`, { kind: "userMessage" }),
      row(4, "item.completed", "turn-1:m2:b0", { kind: "agentMessage", channel: "final", text: "ALPHA and KIWI", answers: [kiwiId] }),
      row(6, "item.completed", `turn-1:input:${mangoId}`, { kind: "userMessage" }),
      row(7, "item.completed", "turn-1:m3:b0", { kind: "agentMessage", channel: "final", text: "MANGO", answers: [mangoId] }),
    ];
    await db.insert(heartbeatRunEvents).values(rows);
    const finals = rows.filter(r => (r.payload.prpEvent.payload as { kind?: string }).kind === "agentMessage")
      .map(r => ({ seq: r.seq, sourceEventId: r.sourceEventId, protocolSchemaVersion: 2, payload: r.payload }));
    const replies = await readSteeredChatReplies(db, { companyId, issueId: issue!.id, agentId, userId, boundaryId: null, runId, sessionId,
      turnId: "turn-1", contextSnapshot, resultJson: { queuedSteeringAcknowledgements: acks }, terminalSourceEventId: `${runId}:7`,
      finals: finals as never, proposedItemIds: new Set(),
      responseInput: { resultJson: {}, nativeFinalAnswer: true, nativeConversationFinalResponse: true, conversationTurnFinished: true, runComments: [] } as never });
    const name = (id: string) => id === alphaId ? "ALPHA" : id === kiwiId ? "KIWI" : id === mangoId ? "MANGO" : id;
    const continuousReplies: Record<string, unknown> = {};
    for (const [index, reply] of (replies ?? []).entries()) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId,
        createdByRunId: runId, body: reply.text, clientRequestId: reply.key, createdAt: at(10_000 + index) }).returning();
      continuousReplies[reply.key] = { commentId: comment!.id, questionCommentIds: reply.questionCommentIds, sourceEventId: reply.sourceEventId };
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at(11_000), resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies })}::jsonb` })
      .where(eq(heartbeatRuns.id, runId));
    const owed = (await unansweredHandedInputs(db, companyId, issue!.id, [alphaId, kiwiId, mangoId])).map(name);
    expect({ replies: (replies ?? []).map(reply => reply.questionCommentIds.map(name)), owed })
      .toEqual({ replies: [["ALPHA", "KIWI"], ["MANGO"]], owed: [] });
  }, 120_000);
});
