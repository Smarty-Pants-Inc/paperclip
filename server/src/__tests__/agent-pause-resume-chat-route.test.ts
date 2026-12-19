import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  statusDecisions, workAssessments,
} from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { agentPauseResumeWakeKey } from "../services/agent-pause-resume.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// The Board's Pause and Resume of a chat agent, through the real routes (POST /agents/:id/pause and
// /agents/:id/resume), the configured lifecycle worker and the real lifecycle driver: the Resume's restart is
// reached from the driver's own ready step, never called directly. No module of ours is replaced. Each run
// executes through the real heartbeat and native session executor; only the provider session the executor drives
// (the NativeSession boundary, in production the Runner process and its transport) is scripted.
//
// The stopped run follows recorded live chat runs' shape: before any provider turn, the Runner records two
// harness.diagnostic provider_startup_ownership events (intent, spawned) under a pre-turn placeholder turn. Two placeholder forms
// are live: the identity the executor gives a fresh Runner (`turn-<runId>`) and the Runner transport's provisional
// turn (`turn_lab_<hex>`). Then the real turn: turn.submitted, turn.started, turn.accepted, the opening's input
// item `<turn>:input:opening`, and after the Pause's interrupt its acknowledgement and Pi's `<turn>:stopped`
// final. The run then succeeds through its result with the stop item as its only comment.
type Spec = readonly [PrpEvent["eventType"], Record<string, unknown>, string?];
type Placeholder = "identity" | "transport";
type Script = { placeholder: Placeholder; beforeInterrupt: (turnId: string) => Spec[]; afterInterrupt: (turnId: string) => Spec[];
  /** A real earlier provider turn of the same run (no answer, no tool): work on the input in another turn. */
  earlierTurn?: boolean };
const placeholderTurn = (form: Placeholder, runId: string) => form === "identity" ? `turn-${runId}`
  : `turn_lab_${randomUUID().replaceAll("-", "")}`;

const startupOwnership = (phase: string): Spec => ["harness.diagnostic", { code: "provider_startup_ownership",
  startup: { phase, provider: "pi_rpc", command: { controllerSeq: 1 } } }];
/** The controller's send names the opening's comment id; the provider's own input item does not. */
const accepted = (turnId: string): Spec[] => [
  ["turn.submitted", { text: `[redacted opening ${provider.opening}]`, envelopeSchema: "paperclip.task_envelope.v1",
    effectiveCollaborationMode: "default", requestedCollaborationMode: "default" }],
  ["turn.started", { status: "inProgress" }],
  ["turn.accepted", { turnId }],
];
const openingInput = (turnId: string): Spec[] => [
  ["item.started", { item: { id: "opening" }, kind: "userMessage", text: "", channel: null }, `${turnId}:input:opening`],
  ["item.completed", { item: { id: "opening" }, kind: "userMessage", text: "", channel: null }, `${turnId}:input:opening`],
];
const interrupted = (turnId: string): Spec[] => [
  ["harness.diagnostic", { code: "provider_interrupt_requested", reason: "person_stop", providerTurnId: "provider-turn", pendingCallIds: [] }],
  ["item.completed", { kind: "interrupt_acknowledgement", text: "Interrupt acknowledged.", reason: "person_stop", status: "acknowledged" },
    `${turnId}:interrupt`],
];
const stopItem = (turnId: string): Spec[] => [
  ["item.completed", { item: { id: "stopped" }, kind: "agentMessage", text: "Stopped.", channel: "final", providerPhase: "final_answer" },
    `${turnId}:stopped`],
  ["turn.completed", { status: "completed", error: null }],
];
/** The opening's input item recorded after the interrupt, as in the recorded run. */
const recorded = (placeholder: Placeholder): Script => ({ placeholder, beforeInterrupt: accepted,
  afterInterrupt: turnId => [...interrupted(turnId), ...openingInput(turnId), ...stopItem(turnId)] });
/** The provider already received the opening (its input item before the interrupt) and the model is still thinking. */
const received = (placeholder: Placeholder): Script => ({ placeholder, beforeInterrupt: turnId => [...accepted(turnId), ...openingInput(turnId)],
  afterInterrupt: turnId => [...interrupted(turnId), ...stopItem(turnId)] });
/** Pi's reasoning item, as recorded: started before the interrupt, completed after it. */
const reasoning = (eventType: "item.started" | "item.completed", turnId: string): Spec => [eventType, { item: { id: `${turnId}:m1:b0`,
  type: "reasoning", status: eventType === "item.started" ? "running" : "completed", channel: "detail" }, kind: "reasoning", channel: "summary" },
  `${turnId}:m1:b0`];
/**
 * The recorded order when the Pause lands while the model is thinking (recorded Pi runs): the opening's input items and
 * Pi's reasoning item before the interrupt; its acknowledgement, the reasoning item's completion and the stop item after.
 */
const thinking = (placeholder: Placeholder): Script => ({ placeholder,
  beforeInterrupt: turnId => [...accepted(turnId), ...openingInput(turnId), reasoning("item.started", turnId)],
  afterInterrupt: turnId => [...interrupted(turnId), reasoning("item.completed", turnId), ...stopItem(turnId)] });
/**
 * A tool call item the Runner records in the turn, with no tool.execution.* record of it. Each kind as the Runner emits
 * it: the Codex driver's own dynamic tool call (codex-session-server-requests.ts, item.started before the handler
 * runs), a Codex ThreadItem passed through as its kind (codex-session-notifications.ts; builtinToolCall from the
 * OpenCode and Cursor app-server proxies), and the Cursor Cloud driver's `tool`.
 */
const toolItem = (eventType: "item.started" | "item.completed", kind: string): Spec => {
  const id = `call_${kind}`;
  if (kind === "dynamicToolCall") return [eventType, { kind, item: eventType === "item.started"
    ? { type: "tool_use", id, name: "paperclip_comment", input: {} }
    : { type: "tool_result", id, tool_use_id: id, result: { ok: true } } }, id];
  if (kind === "tool") return [eventType, { kind, item: { id, type: "mcpToolCall", name: "search",
    status: eventType === "item.started" ? "running" : "completed" } }, id];
  return [eventType, { kind, text: "", channel: null, item: { type: kind, id } }, id];
};
/** The provider had the opening and a tool call item is recorded in its turn before the Pause's interrupt. */
const toolCalled = (events: Spec[]): Script => ({ placeholder: "identity",
  beforeInterrupt: turnId => [...accepted(turnId), ...openingInput(turnId), ...events],
  afterInterrupt: turnId => [...interrupted(turnId), ...stopItem(turnId)] });
/** The tool call item kinds the Runner and its transports emit on item.started and item.completed. */
const runnerToolItemKinds = ["dynamicToolCall", "commandExecution", "fileChange", "mcpToolCall", "builtinToolCall",
  "collabAgentToolCall", "webSearch", "imageView", "imageGeneration", "tool"] as const;
/**
 * Records no stopped-before-answer Pi turn has: the Runner passes any provider item through as its own kind, so a
 * delegation item, the OpenCode proxy's tool items projected as item kinds (tool_call, tool_result), a kind no driver
 * emits today and the model's progress text are each recorded as such. A sub-agent's own items reach the run only as a
 * harness.diagnostic of its notification classified `descendant` (codex-session-notifications.ts).
 */
const unrecordedItems = [
  ["subAgentActivity item.started", [toolItem("item.started", "subAgentActivity")]],
  ["tool_call item.started", [toolItem("item.started", "tool_call")]],
  ["tool_result item.completed", [toolItem("item.completed", "tool_result")]],
  ["an unknown kind, someFutureToolKind item.started", [toolItem("item.started", "someFutureToolKind")]],
  ["a sub-agent's commandExecution, recorded only as a descendant notification diagnostic", [["harness.diagnostic", {
    code: "provider_notification_identity", method: "item/started", classification: "descendant",
    expectedThreadId: "provider-thread", receivedThreadId: "sub-agent-thread", expectedTurnId: "provider-turn",
    receivedTurnId: "sub-agent-turn" }]]],
  ["agentMessage item.completed on the progress channel", [["item.completed", { item: { id: "progress-1", type: "agentMessage",
    phase: "commentary" }, kind: "agentMessage", text: "Looking at it.", channel: "progress" }, "progress-1"]]],
] as const satisfies readonly (readonly [string, readonly Spec[]])[];
/** Any later turn (the restart): the model answers. */
const answers: Script = { placeholder: "identity", beforeInterrupt: turnId => [...accepted(turnId),
  ["item.completed", { item: { id: "msg-1" }, kind: "agentMessage", text: "Answered.", channel: "final", providerPhase: "final_answer" },
    `${turnId}:msg-1`], ["turn.completed", { status: "completed", error: null }]], afterInterrupt: () => [] };

const provider = { next: null as Script | null, interrupts: [] as { runId: string; reason?: string }[], opening: "" };

function scriptedBackend(db: ReturnType<typeof createDb>): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId = "";
    const script = provider.next ?? answers;
    provider.next = null;
    let activeTurnId: string | null = null;
    let seq = 0;
    const turn = Promise.withResolvers<string>();
    const interrupt = Promise.withResolvers<void>();
    const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    const event = (turnId: string, [eventType, payload, itemId]: Spec): PrpEvent => {
      seq += 1;
      return { schema: "paperclip.prp.event.v3", schemaVersion: 3, sourceKind: "runner", sourceInstanceId,
        sourceEventId: `${sourceInstanceId}:${identity.runId}:${seq}`, sourceSeq: seq, runId: identity.runId,
        normalizedSessionId: identity.sessionId, turnId, ...(itemId ? { itemId } : {}), priority: 0,
        emittedAt: new Date().toISOString(), eventType, payload };
    };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      steer: async () => {},
      interrupt: async input => { provider.interrupts.push({ runId: identity.runId, reason: input.reason }); interrupt.resolve(); },
      startTurn: async () => {
        const turnId = `turn-${randomUUID()}`;
        activeTurnId = turnId;
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        // Before any provider turn, the Runner's own records carry its pre-turn placeholder turn.
        const placeholder = placeholderTurn(script.placeholder, identity.runId);
        for (const phase of ["intent", "spawned"]) yield event(placeholder, startupOwnership(phase));
        if (script.earlierTurn) {
          const earlier = `turn-${randomUUID()}`;
          for (const spec of accepted(earlier)) yield event(earlier, spec);
        }
        for (const spec of script.beforeInterrupt(turnId)) {
          if (spec[0] === "turn.completed") activeTurnId = null;
          yield event(turnId, spec);
        }
        if (activeTurnId === null) return;
        await interrupt.promise;
        for (const spec of script.afterInterrupt(turnId)) {
          if (spec[0] === "turn.completed") activeTurnId = null;
          yield event(turnId, spec);
        }
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: "scripted-session", identity, providerSessionId: "scripted-provider-session",
        cursor: null, activeTurnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { interrupt.resolve(); },
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        sourceInstanceId = run?.runnerInstanceId ?? randomUUID();
        return { kind: "mock", name: "scripted-pi-session", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
  };
}

const support = await getRecoveryPostgresSupport({});
describe.skipIf(!support.supported)("a Board Pause and Resume of a chat agent whose opening's turn the Pause stopped", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let worker: ReturnType<typeof configureAgentLifecycle>;
  beforeAll(async () => {
    const setup = createDb(fixture.current.temporary.connectionString);
    await instanceSettingsService(setup).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
  });
  beforeEach(() => {
    db = createDb(fixture.current.temporary.connectionString);
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: scriptedBackend(db) });
    // The server's lifecycle worker with the real lifecycle driver: the routes schedule it, its ready step
    // (driver.onReady) restarts the work a Pause stopped.
    worker = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    provider.next = null; provider.interrupts = []; provider.opening = "";
  });
  afterEach(async () => {
    await waitForCondition("this case's runs to settle", () => heartbeat.getTaskDrainStatus().quiescent, 30_000).catch(() => {});
    await worker.stop();
    resetProcessRunAdmissionForTests();
  });
  const settled = () => waitForCondition("the runs to settle", () => heartbeat.getTaskDrainStatus().quiescent, 30_000);

  async function chat(script: Script) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "openai/gpt-5" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with OPENING", clientRequestId: randomUUID() }).returning();
    provider.next = script; provider.opening = opening!.id;
    expect(await deliverConversationComments(db, issue!, heartbeat.wakeup)).toBe("delivered");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const f = { companyId, agentId, issueId, userId, openingId: opening!.id, runId: run!.id };
    await waitForCondition("the opening's turn to be accepted", async () => (await events(f))
      .filter(event => event.type === "turn.accepted").length === (script.earlierTurn ? 2 : 1), 30_000);
    return f;
  }
  type Chat = Awaited<ReturnType<typeof chat>>;

  function board(f: Chat) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      // The Board: a signed-in instance admin (managing agents needs it or an agents:create grant).
      req.actor = { type: "board", userId: f.userId, companyIds: [f.companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    return app;
  }

  const runRow = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  const agentRow = async (f: Chat) => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
  async function events(f: { companyId: string; runId: string }, source = true) {
    return (await db.select({ type: heartbeatRunEvents.eventType, prp: sql<Record<string, unknown> | null>`${heartbeatRunEvents.payload}->'prpEvent'` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, f.companyId),
        source ? eq(heartbeatRunEvents.runId, f.runId) : sql`${heartbeatRunEvents.runId} <> ${f.runId}`)).orderBy(heartbeatRunEvents.seq))
      .map(event => ({ type: event.type, turn: event.prp?.turnId as string | undefined, item: event.prp?.itemId as string | undefined,
        runner: event.prp?.sourceKind === "runner", kind: (event.prp?.payload as { kind?: string } | undefined)?.kind,
        code: (event.prp?.payload as { code?: string } | undefined)?.code,
        channel: (event.prp?.payload as { channel?: string } | undefined)?.channel }));
  }
  const otherRuns = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.runId);
  const answersOf = async (f: Chat) => (await otherRuns(f)).filter(run => run.status !== "cancelled"
    && queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot }).includes(f.openingId));
  const restartWakes = async (f: Chat) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    eq(agentWakeupRequests.idempotencyKey, agentPauseResumeWakeKey(f.runId))));
  async function rest(f: Chat) {
    const other = await events(f, false);
    const comments = (await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId),
      eq(issueComments.authorType, "agent")))).filter(comment => comment.createdByRunId !== f.runId);
    return { comments, finals: other.filter(event => event.type === "item.completed" && event.kind === "agentMessage" && event.channel === "final") };
  }
  async function report(label: string, f: Chat) {
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    console.info(label, JSON.stringify({ agent: await agentRow(f).then(agent => `${agent.status}/${agent.lifecycleState}`),
      wakes: (await restartWakes(f)).map(wake => wake.status),
      runs: runs.map(run => ({ id: run.id.slice(0, 8), source: run.id === f.runId, status: run.status,
        marks: Object.keys(run.resultJson ?? {}).filter(key => ["pauseTurnStop", "pauseStop", "agentPauseResume", "presentationDecision"].includes(key)),
        carried: (run.resultJson?.agentPauseResume as { carriedCommentIds?: unknown } | undefined)?.carriedCommentIds,
        reason: (run.contextSnapshot as { wakeReason?: string } | null)?.wakeReason })) }));
  }

  /** The configured lifecycle worker's revisits until the agent's lifecycle settles (the server's coordinator
   * revisits a pending step when its retry comes due; here its retry time is brought forward). */
  async function lifecycleSettles(f: Chat, state: "paused" | "ready") {
    await waitForCondition(`the agent to be ${state}`, async () => {
      await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} - 'retryAt'` })
        .where(and(eq(agents.id, f.agentId), sql`${agents.lifecycleOperation} is not null`));
      await worker.process(f.agentId);
      return (await agentRow(f)).lifecycleState === state;
    }, 60_000);
  }

  /** POST /agents/:id/pause while the opening's turn is live: its interrupt reaches the provider, Pi stops the turn. */
  async function pause(f: Chat) {
    const response = await request(board(f)).post(`/api/agents/${f.agentId}/pause`).send({});
    expect(response.status).toBe(200);
    await waitForCondition("the stopped run to end", async () => (await runRow(f)).status !== "running", 30_000);
    await settled();
    await lifecycleSettles(f, "paused");
  }
  /**
   * POST /agents/:id/resume, then the configured lifecycle worker's ready step (the real driver's onReady). The
   * driver owns its own heartbeat (in production with the real Runner), so run admission is closed while it saves
   * its runs; the heartbeat driving the scripted provider then starts the queued runs, as the run worker does.
   */
  async function resume(f: Chat) {
    closeProcessRunAdmission();
    const response = await request(board(f)).post(`/api/agents/${f.agentId}/resume`).send({});
    expect(response.status).toBe(200);
    await lifecycleSettles(f, "ready");
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await settled();
  }

  /** The stopped run's stored records: the startup diagnostics under the placeholder turn, the rest under the stopped turn. */
  async function stoppedRunShape(f: Chat, placeholder: Placeholder) {
    const source = (await events(f)).filter(event => event.runner);
    const startup = source.filter(event => event.type === "harness.diagnostic" && event.code === "provider_startup_ownership");
    const turn = source.filter(event => event.type === "turn.accepted").at(-1)!.turn!;
    expect(startup).toHaveLength(2);
    expect(new Set(startup.map(event => event.turn)).size).toBe(1);
    expect(startup[0]!.turn).toMatch(placeholder === "identity" ? new RegExp(`^turn-${f.runId}$`) : /^turn_lab_[0-9a-f]{32}$/);
    expect(startup[0]!.turn).not.toBe(turn);
    expect(source.findIndex(event => event.type === "turn.submitted")).toBeGreaterThan(source.lastIndexOf(startup[1]!));
    expect(await runRow(f)).toMatchObject({ status: "succeeded", resultJson: { pauseTurnStop: expect.any(Object),
      pauseStop: { holds: ["manual"] }, presentationDecision: { schema: "paperclip.run_presentation_decision.v1",
        commentAction: "create", chosenSource: "final_agent_message" } } });
    // Finalized the way a chat turn ends: the task keeps its status (conversation_turn_finished), the work yielded.
    expect((await db.select().from(statusDecisions).where(eq(statusDecisions.runId, f.runId))).map(row => row.reasonCode))
      .toContain("conversation_turn_finished");
    expect((await db.select().from(workAssessments).where(eq(workAssessments.runId, f.runId))).map(row => row.assessmentJson))
      .toContainEqual(expect.objectContaining({ reportedDisposition: "yielded" }));
    // The chat settled waiting on the stop item.
    expect((await db.select({ state: issues.conversationState, status: issues.status }).from(issues).where(eq(issues.id, f.issueId)))[0])
      .toEqual({ state: "waiting", status: "in_review" });
    return { source, turn };
  }

  it.each([
    ["the recorded order, `turn-<runId>` placeholder", recorded("identity")],
    ["the provider already had the opening, `turn-<runId>` placeholder", received("identity")],
    ["the recorded order, `turn_lab_*` placeholder", recorded("transport")],
    ["the provider already had the opening, `turn_lab_*` placeholder", received("transport")],
    ["the model was thinking (its reasoning item), `turn-<runId>` placeholder", thinking("identity")],
  ] as const)("answers the opening exactly once after a Board Pause and Resume through the routes (%s)", async (_shape, script) => {
    const f = await chat(script);
    await pause(f);
    expect(provider.interrupts).toEqual([{ runId: f.runId, reason: "person_stop" }]);
    // The stopped run: startup diagnostics under the placeholder turn, then the one real turn, ended by Pi's stop item.
    const { source, turn } = await stoppedRunShape(f, script.placeholder);
    expect(source.filter(event => !(event.type === "harness.diagnostic" && event.code === "provider_startup_ownership"))
      .every(event => event.turn === turn)).toBe(true);
    expect(source.filter(event => event.kind === "userMessage").map(event => event.item)).toEqual([`${turn}:input:opening`, `${turn}:input:opening`]);
    expect(await answersOf(f)).toEqual([]);

    await carriedOnce(f);
  }, 180_000);

  /** Resume through the routes carries the opening into one restart that answers it; a second Pause and Resume adds nothing. */
  async function carriedOnce(f: Chat) {
    await resume(f);
    await report("resumed through the routes:", f);
    // The Resume's restart carried the opening, and its wake was saved, not skipped.
    expect((await runRow(f)).resultJson?.agentPauseResume).toMatchObject({ carriedCommentIds: [f.openingId] });
    const wakes = await restartWakes(f);
    expect(wakes, "one agent_pause_resumed wake").toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "agent_pause_resumed" });
    expect(wakes[0]!.status).not.toBe("skipped");
    const answered = await answersOf(f);
    expect(answered, "one restart run answering the opening").toHaveLength(1);
    expect(answered[0]!.contextSnapshot).toMatchObject({ wakeReason: "agent_pause_resumed", interruptedRunId: f.runId,
      wakeCommentId: f.openingId, wakeCommentIds: [f.openingId] });
    expect((await otherRuns(f)).filter(run => run.status !== "cancelled").map(run => run.id)).toEqual([answered[0]!.id]);
    const after = await rest(f);
    expect(after.comments, "one answering comment").toHaveLength(1);
    expect(after.comments[0]!.createdByRunId).toBe(answered[0]!.id);
    expect(after.finals, "one final").toHaveLength(1);

    // A second Pause and Resume through the routes adds nothing.
    const response = await request(board(f)).post(`/api/agents/${f.agentId}/pause`).send({});
    expect(response.status).toBe(200);
    await lifecycleSettles(f, "paused");
    await resume(f);
    expect((await answersOf(f)).map(run => run.id)).toEqual([answered[0]!.id]);
    expect(await restartWakes(f)).toHaveLength(1);
    const again = await rest(f);
    expect(again.comments).toHaveLength(1);
    expect(again.finals).toHaveLength(1);
  }

  /**
   * A recorded stopped run's presentation decision (a Pi turn the Pause stopped while the model was reasoning): the
   * run's stop comment is presented as "reuse", not "create". Two presenters write it: the committed-response
   * presenter (native-run-finalizer.ts) posts the stop item as this run's comment once the run has finished, and the
   * live completion path (run-completion.ts) then finds that comment as the run's existing comment with the same text,
   * so the resolver (heartbeat-run-summary.ts, native conversation final) records "reuse" of it over the "create".
   * Which presenter wins is timing the test cannot order, so the stopped run is finalized for real and its decision is
   * then set to the recorded one: same source, same stop item, commentAction "reuse", the recorded reason codes.
   */
  async function presentedAsReuse(f: Chat, commentId: string) {
    const run = await runRow(f);
    const shown = run.resultJson!.presentationDecision as Record<string, unknown>;
    await db.update(heartbeatRuns).set({ resultJson: { ...run.resultJson, presentationDecision: { ...shown, commentAction: "reuse", commentId,
      reasonCodes: ["latest_non_empty_completed_final_agent_message", "native_conversation_final_precedence"] } } })
      .where(eq(heartbeatRuns.id, f.runId));
  }
  const ownComments = async (f: Chat) => db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId),
    eq(issueComments.createdByRunId, f.runId)));

  it("answers the opening exactly once when the stopped run presented its own stop comment as reuse (recorded decision)", async () => {
    const f = await chat(thinking("identity"));
    await pause(f);
    await stoppedRunShape(f, "identity");
    const own = await ownComments(f);
    expect(own.map(comment => [comment.body, comment.authorAgentId])).toEqual([["Stopped.", f.agentId]]);
    await presentedAsReuse(f, own[0]!.id);
    expect((await runRow(f)).resultJson?.presentationDecision).toMatchObject({ commentAction: "reuse", commentId: own[0]!.id,
      chosenSource: "final_agent_message" });
    await carriedOnce(f);
  }, 180_000);

  // Contrasts: "reuse" carries only this run's own stop comment.
  it("does not carry the opening when the stopped run's reuse names a comment another, earlier run created", async () => {
    const f = await chat(thinking("identity"));
    await pause(f);
    await stoppedRunShape(f, "identity");
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      createdAt: new Date(Date.now() - 3_600_000), finishedAt: new Date(Date.now() - 3_500_000) }).returning();
    const [theirs] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: earlier!.id, body: "Stopped.", createdAt: new Date(Date.now() - 3_500_000) }).returning();
    await presentedAsReuse(f, theirs!.id);
    await notCarriedAfterResume(f, "reuse of another run's comment");
  }, 180_000);

  it("does not carry the opening when the stopped run's reuse names its own comment that is not the stop item", async () => {
    const f = await chat(thinking("identity"));
    await pause(f);
    await stoppedRunShape(f, "identity");
    const [own] = await ownComments(f);
    await db.update(issueComments).set({ body: "Looking at it." }).where(eq(issueComments.id, own!.id));
    await presentedAsReuse(f, own!.id);
    await notCarriedAfterResume(f, "reuse of its own comment that is not the stop item");
  }, 180_000);

  async function notCarriedAfterResume(f: Chat, shape: string) {
    await resume(f);
    await report(`resumed through the routes (${shape}):`, f);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
    for (const wake of await restartWakes(f)) {
      expect(wake.payload as Record<string, unknown> | null).not.toMatchObject({ commentId: expect.anything() });
      expect(queuedCommentIdsFromWakePayload(wake.payload)).not.toContain(f.openingId);
    }
    expect(await answersOf(f)).toEqual([]);
  }

  // Contrast: a real earlier provider turn of the same run (its own turn.submitted, started and accepted) is work on the
  // input in another turn. Only the startup diagnostics before the first turn are set aside, so this still blocks the carry.
  it("does not carry the opening when the stopped run had a real second turn", async () => {
    const f = await chat({ ...recorded("identity"), earlierTurn: true });
    await pause(f);
    const { source, turn } = await stoppedRunShape(f, "identity");
    const realTurns = new Set(source.filter(event => event.type === "turn.accepted").map(event => event.turn));
    expect(realTurns.size, "two real turns").toBe(2);
    expect(realTurns.has(turn)).toBe(true);
    await resume(f);
    await report("resumed through the routes (a real second turn):", f);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
    expect(await answersOf(f)).toEqual([]);
    expect((await rest(f)).comments).toEqual([]);
  }, 180_000);

  // A tool call item in the turn is work on the input even when no tool.execution.* record of it exists (the Codex
  // driver records item.started for a dynamic tool call before its handler runs). The carry is only for a turn whose
  // records prove no tool started: nothing is carried, and the chat's bare restart is what it is without a carry.
  it.each([
    ...runnerToolItemKinds.map(kind => [`${kind} item.started`, [toolItem("item.started", kind)]] as const),
    ["dynamicToolCall item.completed only", [toolItem("item.completed", "dynamicToolCall")]] as const,
  ])("does not carry the opening when the stopped turn recorded a tool call item without a tool.execution record (%s)",
    (shape, tool) => notCarried(shape, tool), 180_000);

  // Closed by default: an item of any kind a stopped-before-answer Pi turn does not record, or a sub-agent's record, is
  // work on the input (a delegation, a tool kind no list names yet, the model's progress text). Nothing is carried.
  it.each(unrecordedItems)("does not carry the opening when the stopped turn recorded an item or sub-agent record no stopped Pi turn has (%s)",
    (shape, items) => notCarried(shape, items), 180_000);

  async function notCarried(shape: string, tool: readonly Spec[]) {
    const f = await chat(toolCalled([...tool]));
    await pause(f);
    const { source, turn } = await stoppedRunShape(f, "identity");
    const [eventType, payload, itemId] = tool[0]!;
    expect(source.filter(event => itemId ? event.item === itemId : event.type === eventType && event.code === payload.code)
      .map(event => [event.type, event.kind, event.turn])).toEqual([[eventType, payload.kind, turn]]);
    expect(source.filter(event => event.type.startsWith("tool.execution."))).toEqual([]);
    await resume(f);
    await report(`resumed through the routes (${shape}):`, f);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
    for (const wake of await restartWakes(f)) {
      expect(wake.payload as Record<string, unknown> | null).not.toMatchObject({ commentId: expect.anything() });
      expect(queuedCommentIdsFromWakePayload(wake.payload)).not.toContain(f.openingId);
    }
    expect(await answersOf(f)).toEqual([]);
    expect((await rest(f)).comments).toEqual([]);
  }
});
