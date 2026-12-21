import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { steerCommittedQueuedComment } from "../../modules/wake-queue/index.js";
import { unansweredHandedInputs } from "../conversation-owed-input.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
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
