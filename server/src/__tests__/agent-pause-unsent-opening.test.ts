import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeProcessRunAdmission, isProcessRunAdmissionClosed, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { agentPauseResumeWakeKey } from "../services/agent-pause-resume.js";
import { deliverSteeredMessage } from "../services/queued-comment-steering.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// No module of ours is replaced. Each run executes through the real heartbeat and native session executor;
// only the provider session the executor drives (the NativeSession boundary, which in production is the
// Runner process and its transport) is a scripted stand-in. A Pause or Stop reaches it through the real
// path: the lifecycle's pausing host step -> run control -> pause-turn-before-cancel -> the executor's
// interruptNativeTurn -> session.interrupt. The executor records every event, writes the presentation
// decision and the run's comment, and settles the chat itself.
//
// The scripted stopped turn follows a recorded paused run's event order, all from the Runner: turn.submitted
// (text, envelopeSchema, collaboration modes), turn.started (status inProgress), turn.accepted, a
// provider.notice.recorded, and after the interrupt harness.diagnostic (provider_interrupt_requested,
// reason person_stop), item.completed interrupt_acknowledgement (reason person_stop, status acknowledged),
// item.started / item.completed userMessage, item.completed agentMessage <turn>:stopped on the final
// channel, then turn.completed (status completed). The run then succeeds (yielded) with the stop item as
// its presented comment. Field names follow that run; texts and ids are redacted placeholders.
type Spec = readonly [PrpEvent["eventType"], Record<string, unknown>, string?];
type Script = { beforeInterrupt: (turnId: string) => Spec[]; afterInterrupt: (turnId: string) => Spec[] };

const accepted = (turnId: string): Spec[] => [
  ["turn.submitted", { text: "[redacted opening]", envelopeSchema: "paperclip.task_envelope.v1",
    effectiveCollaborationMode: "default", requestedCollaborationMode: "default" }],
  ["turn.started", { status: "inProgress" }],
  ["turn.accepted", { turnId }],
  // Category and text redacted: the recorded notice is not about the stop.
  ["provider.notice.recorded", { schema: "paperclip.provider.notice.v1", noticeId: "redacted-notice", severity: "info",
    category: "redacted", scope: "turn", recoverable: true, userActionable: false, summary: "Redacted notice." }],
];
/** Pi's end of the stopped turn; it hands back the steered messages it had not used (`returned`). */
const stopped = (returned: () => string[] = () => []) => (turnId: string): Spec[] => [
  ["harness.diagnostic", { code: "provider_interrupt_requested", reason: "person_stop", providerTurnId: "provider-turn", pendingCallIds: [] }],
  ["item.completed", { kind: "interrupt_acknowledgement", text: "Interrupt acknowledged.", reason: "person_stop", status: "acknowledged" },
    `${turnId}:interrupt`],
  ["item.started", { item: { id: "input-1" }, kind: "userMessage", text: "", channel: null }, `${turnId}:input-1`],
  ["item.completed", { item: { id: "input-1" }, kind: "userMessage", text: "", channel: null }, `${turnId}:input-1`],
  ...(returned().length ? [["provider.notice.recorded", { schema: "paperclip.provider.notice.v1", noticeId: "pi-stop-returned-input",
    severity: "info", category: "pi_stop_returned_input", scope: "turn", recoverable: true, userActionable: false,
    summary: "Returned input.", details: [{ name: "returnedCommentIds", value: returned().join(",") }] }] as const] : []),
  ["item.completed", { item: { id: "stopped" }, kind: "agentMessage", text: "Stopped.", channel: "final", providerPhase: "final_answer" },
    `${turnId}:stopped`],
  ["turn.completed", { status: "completed", error: null }],
];
const recordedOrder = (returnsSteered = false): Script => ({ beforeInterrupt: accepted,
  afterInterrupt: stopped(() => returnsSteered ? provider.steered : []) });
/** The model answered before the Pause landed. */
const answeredBeforeStop: Script = { beforeInterrupt: turnId => [...accepted(turnId),
  ["item.completed", { item: { id: "msg-1" }, kind: "agentMessage", text: "Here is the answer.", channel: "final",
    providerPhase: "final_answer" }, `${turnId}:msg-1`]], afterInterrupt: stopped() };
/** A tool had started before the interrupt was acknowledged. */
const toolStarted: Script = { beforeInterrupt: turnId => [...accepted(turnId),
  ["tool.execution.started", { callId: "call-1", toolName: "shell", input: {} }, `${turnId}:call-1`]],
  afterInterrupt: turnId => { const [diagnostic, ...rest] = stopped()(turnId);
    return [[diagnostic![0], { ...diagnostic![1], pendingCallIds: ["call-1"] }], ...rest]; } };
/** The provider already has the opening (its userMessage item started and completed) and the model is still thinking
 * when the Pause lands: no tool and no final before the interrupt; Pi then ends the turn with its stop item. With
 * `sourced`, the input item is the opening's own sourced input (`<turn>:input:<opening id>`). */
const receivedThenStopped = (sourced: boolean): Script => ({ beforeInterrupt: turnId => [...accepted(turnId),
  ...stopped()(turnId).filter(spec => spec[1].kind === "userMessage")
    .map(([type, payload, itemId]): Spec => [type, payload, sourced ? `${turnId}:input:${provider.opening}` : itemId])],
  afterInterrupt: turnId => stopped()(turnId).filter(spec => spec[1].kind !== "userMessage") });
/** Any later turn (a restart or a follow-up): the model answers. */
const answers: Script = { beforeInterrupt: turnId => [accepted(turnId)[0]!, ["turn.started", { status: "inProgress" }], ["turn.accepted", { turnId }],
  ["item.completed", { item: { id: "msg-1" }, kind: "agentMessage", text: "Answered.", channel: "final", providerPhase: "final_answer" },
    `${turnId}:msg-1`], ["turn.completed", { status: "completed", error: null }]], afterInterrupt: () => [] };

/** The provider sessions of this file: the next opened session takes `next`, any other answers. */
const provider = { next: null as Script | null, interrupts: [] as { runId: string; reason?: string }[], steered: [] as string[],
  /** The opening of the case's chat, for a script whose input item is sourced. */
  opening: "" };

function scriptedBackend(db: ReturnType<typeof createDb>): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId = "";
    const script = provider.next ?? answers;
    provider.next = null;
    let activeTurnId: string | null = null;
    let seq = 0;
    const turn = Promise.withResolvers<string>();
    const interrupted = Promise.withResolvers<void>();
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
      steer: async input => { if (input.correlationId) provider.steered.push(input.correlationId); },
      interrupt: async input => { provider.interrupts.push({ runId: identity.runId, reason: input.reason }); interrupted.resolve(); },
      startTurn: async () => {
        const turnId = `turn-${randomUUID()}`;
        activeTurnId = turnId;
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        for (const spec of script.beforeInterrupt(turnId)) {
          if (spec[0] === "turn.completed") activeTurnId = null;
          yield event(turnId, spec);
        }
        if (activeTurnId === null) return;
        await interrupted.promise;
        for (const spec of script.afterInterrupt(turnId)) {
          if (spec[0] === "turn.completed") activeTurnId = null;
          yield event(turnId, spec);
        }
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: "scripted-session", identity, providerSessionId: "scripted-provider-session",
        cursor: null, activeTurnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { interrupted.resolve(); },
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

// An Agent Chat whose opening message's run is live on Pi. The person pauses the agent from the Board while
// the turn is live; the turn acknowledges the interrupt and Pi ends it with its own stop item, which the run
// presents as its reply. The run succeeds and the chat settles waiting on that reply. The person then
// resumes: the lifecycle's ready step, stranded recovery and the saved-receipt worker passes. The model
// seeing its stopped input again on the restart is the recovery: one answer, never two.
const support = await getRecoveryPostgresSupport({});
describe.skipIf(!support.supported)("an agent Pause whose interrupt stops a chat opening's turn before any answer", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let driver: ReturnType<typeof createLifecycleDriver>;
  beforeAll(async () => {
    const setup = createDb(fixture.current.temporary.connectionString);
    await instanceSettingsService(setup).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
  });
  beforeEach(() => {
    db = createDb(fixture.current.temporary.connectionString);
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: scriptedBackend(db) });
    driver = createLifecycleDriver(db, {} as never);
    provider.next = null; provider.interrupts = []; provider.steered = []; provider.opening = "";
  });
  afterEach(async () => {
    await waitForCondition("this case's runs to settle", () => heartbeat.getTaskDrainStatus().quiescent, 30_000).catch(() => {});
    resetProcessRunAdmissionForTests();
  });
  const settled = () => waitForCondition("the runs to settle", () => heartbeat.getTaskDrainStatus().quiescent, 30_000);

  async function company() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `U${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "openai/gpt-5" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [chat] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with OPENING", clientRequestId: randomUUID() }).returning();
    return { companyId, agentId, issueId, userId, chat: chat!, openingId: opening!.id };
  }

  /** The opening's run, executing through the scripted provider until its turn is live (accepted). */
  async function live(script: Script) {
    const c = await company();
    provider.next = script; provider.opening = c.openingId;
    expect(await deliverConversationComments(db, c.chat, heartbeat.wakeup)).toBe("delivered");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, c.companyId));
    const f = { ...c, runId: run!.id };
    await waitForCondition("the opening's turn to be accepted", async () => (await stored(f, { source: true }))
      .events.some(event => event.type === "turn.accepted"), 30_000);
    expect((await runRow(f)).status).toBe("running");
    return f;
  }
  type Chat = Awaited<ReturnType<typeof live>>;

  const agentRow = async (f: Chat) => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
  const runRow = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  const chatState = async (f: Chat) => (await db.select({ state: issues.conversationState, status: issues.status }).from(issues)
    .where(eq(issues.id, f.issueId)))[0];

  /** The stored records of the stopped run (`source`) or of every other run of the case. */
  async function stored(f: { companyId: string; runId: string }, options: { source: boolean }) {
    const mine = options.source ? eq(heartbeatRunEvents.runId, f.runId) : sql`${heartbeatRunEvents.runId} <> ${f.runId}`;
    const events = (await db.select({ type: heartbeatRunEvents.eventType, prp: sql<Record<string, unknown> | null>`${heartbeatRunEvents.payload}->'prpEvent'` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, f.companyId), mine)).orderBy(heartbeatRunEvents.seq))
      .map(event => ({ type: event.type, item: event.prp?.itemId as string | undefined, runner: event.prp?.sourceKind === "runner",
        kind: (event.prp?.payload as { kind?: string } | undefined)?.kind, channel: (event.prp?.payload as { channel?: string } | undefined)?.channel }));
    const comments = (await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.authorType, "agent"))))
      .filter(comment => (comment.createdByRunId === f.runId) === options.source);
    return { events, comments,
      finals: events.filter(event => event.type === "item.completed" && event.kind === "agentMessage" && event.channel === "final"),
      toolStarts: events.filter(event => event.type === "tool.execution.started") };
  }
  /** Runs other than the stopped one that carry the comment: each is one answer of it. */
  async function answersOf(f: Chat, commentId: string) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).filter(run => run.id !== f.runId
      && run.status !== "cancelled" && queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot }).includes(commentId));
  }
  const otherRuns = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.runId);
  async function report(label: string, f: Chat, other?: Record<string, string>) {
    const names: Record<string, string> = { [f.openingId]: "OPENING", ...other };
    const name = (ids: unknown) => (Array.isArray(ids) ? ids : []).map(id => names[String(id)] ?? String(id).slice(0, 8));
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    const source = await stored(f, { source: true }), rest = await stored(f, { source: false });
    console.info(label, JSON.stringify({ interrupts: provider.interrupts.length, chat: await chatState(f),
      sourceEvents: source.events.filter(event => !event.type.startsWith("native.")).map(event => event.kind ? `${event.type}:${event.kind}` : event.type),
      runs: runs.map(run => ({ id: run.id.slice(0, 8), source: run.id === f.runId, status: run.status, error: run.errorCode ?? undefined,
        marks: Object.keys(run.resultJson ?? {}).filter(key => ["pauseTurnStop", "personStop", "pauseStop", "agentPauseResume", "presentationDecision"].includes(key)),
        carried: name((run.resultJson?.agentPauseResume as { carriedCommentIds?: unknown } | undefined)?.carriedCommentIds),
        reason: (run.contextSnapshot as { wakeReason?: string } | null)?.wakeReason,
        comments: name(queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot })) })),
      otherFinals: rest.finals.length, otherComments: rest.comments.length, otherToolStarts: rest.toolStarts.length }));
  }

  /** A Board Pause: the lifecycle's pause command (a manual hold, the agent pausing with that cause),
   * then the lifecycle worker's pausing host step, which stops the agent's runs. */
  async function pause(f: Chat) {
    await db.update(agents).set({ status: "paused", pausedAt: new Date(), lifecycleState: "pausing", lifecycleHolds: ["manual"],
      pauseReason: "manual", lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 0,
        resumeState: "ready", pauseCause: { holds: ["manual"], companyPauseReason: null } } }).where(eq(agents.id, f.agentId));
    return hostStep(f);
  }
  /** The lifecycle worker's pausing host step; pending while an interrupted turn is still ending. */
  async function hostStep(f: Chat) {
    const step = await driver.runHost(await agentRow(f));
    if (step === "complete") await db.update(agents).set({ lifecycleState: "paused" }).where(eq(agents.id, f.agentId));
    return step;
  }
  /**
   * Resume: the agent becomes ready, the lifecycle's ready step, then stranded recovery and worker passes 30 s
   * apart. The lifecycle driver owns its own heartbeat (in production with the real Runner), so run admission is
   * closed while these steps save their runs; the heartbeat driving the scripted provider then starts the queued
   * runs, as the process's run worker does.
   */
  async function resume(f: Chat) {
    await settled();
    await db.update(agents).set({ status: "idle", pausedAt: null, lifecycleState: "ready", lifecycleHolds: [], pauseReason: null })
      .where(eq(agents.id, f.agentId));
    const keepClosed = isProcessRunAdmissionClosed();
    closeProcessRunAdmission();
    await driver.onReady!(await agentRow(f));
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
    if (keepClosed) return;
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await settled();
  }

  /** Pause with the turn live after acceptance: the real interrupt reaches the provider and the turn ends with its stop item. */
  async function pausedAfterAcceptance(f: Chat, options: { returned?: boolean } = {}) {
    expect(await pause(f)).toEqual({ pending: "run_not_terminal" });
    expect(provider.interrupts).toEqual([{ runId: f.runId, reason: "person_stop" }]);
    await waitForCondition("the stopped run to end", async () => (await runRow(f)).status !== "running", 30_000);
    await settled();
    expect(await runRow(f)).toMatchObject({ status: "succeeded", resultJson: { pauseTurnStop: expect.any(Object), presentationDecision: {
      schema: "paperclip.run_presentation_decision.v1", commentAction: "create", chosenSource: "final_agent_message" } } });
    // The chat settles waiting on the stop item, unless a handed-back message is still owed.
    if (!options.returned) expect(await chatState(f)).toEqual({ state: "waiting", status: "in_review" });
    expect(await hostStep(f)).toBe("complete");
  }

  // RED on the unfixed tree: the run succeeded with only the stop item, the chat settled waiting on it, and the
  // Resume's restart carried only the stopped run's id, so its admission skipped it: never answered.
  it("answers an accepted opening with no answer exactly once after the Resume (one answering comment, one final)", async () => {
    const f = await live(recordedOrder());
    await pausedAfterAcceptance(f);
    // The stopped run's own stored records are the recorded order: the stop item is its only final and comment.
    const source = await stored(f, { source: true });
    expect(source.events.filter(event => event.runner).map(event => event.kind ? `${event.type}:${event.kind}` : event.type)).toEqual([
      "turn.submitted", "turn.started", "turn.accepted", "provider.notice.recorded", "harness.diagnostic",
      "item.completed:interrupt_acknowledgement", "item.started:userMessage", "item.completed:userMessage",
      "item.completed:agentMessage", "turn.completed"]);
    expect(source.finals.map(event => event.item)).toEqual([expect.stringMatching(/:stopped$/)]);
    expect(source.comments).toHaveLength(1);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    await resume(f);
    await report("resumed (recorded order):", f);
    const answers = await answersOf(f, f.openingId);
    expect(answers, "the opening must be answered exactly once after the Resume").toHaveLength(1);
    expect(answers[0]!.contextSnapshot).toMatchObject({ wakeReason: "agent_pause_resumed", interruptedRunId: f.runId,
      wakeCommentId: f.openingId, commentId: f.openingId, wakeCommentIds: [f.openingId] });
    // A second Resume (or the run's end calling the same restart) adds nothing.
    await pause(f); await resume(f);
    await heartbeat.resumeAgentPauseTurnStops(f.companyId, f.agentId);
    await settled();
    expect(await answersOf(f, f.openingId)).toHaveLength(1);
    const rest = await stored(f, { source: false });
    expect(rest.comments, "exactly one answering comment").toHaveLength(1);
    expect(rest.finals, "exactly one final").toHaveLength(1);
  }, 120_000);

  // The provider received the opening before the interrupt (its opening input pair is recorded first) and the model
  // was still thinking: no tool, no real final. The opening is carried too. The restart shows the model the
  // opening again; that is accepted behaviour, because the stopped turn produced no answer and ran no tool, and the
  // person still gets exactly one answer.
  it.each([["an unsourced input item", false], ["the opening's own sourced input item", true]] as const)(
    "answers an opening the provider already received (%s), paused while the model was still thinking, exactly once", async (shape, sourced) => {
    const f = await live(receivedThenStopped(sourced));
    await pausedAfterAcceptance(f);
    const source = await stored(f, { source: true });
    // The opening input pair is stored before the interrupt and its acknowledgement; no tool, the stop item is the only final.
    expect(source.events.filter(event => event.runner).map(event => event.kind ? `${event.type}:${event.kind}` : event.type)).toEqual([
      "turn.submitted", "turn.started", "turn.accepted", "provider.notice.recorded", "item.started:userMessage",
      "item.completed:userMessage", "harness.diagnostic", "item.completed:interrupt_acknowledgement", "item.completed:agentMessage",
      "turn.completed"]);
    expect(source.events.filter(event => event.runner && event.kind === "userMessage").map(event => event.item)).toEqual(Array(2)
      .fill(sourced ? expect.stringMatching(new RegExp(`:input:${f.openingId}$`)) : expect.stringMatching(/:input-1$/)));
    expect(source.toolStarts).toEqual([]);
    expect(source.finals.map(event => event.item)).toEqual([expect.stringMatching(/:stopped$/)]);
    expect(source.comments).toHaveLength(1);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    await resume(f);
    await report(`resumed (provider had the opening, ${shape}):`, f);
    const answers = await answersOf(f, f.openingId);
    expect(answers, "the opening must be answered exactly once after the Resume").toHaveLength(1);
    expect(answers[0]!.contextSnapshot).toMatchObject({ wakeReason: "agent_pause_resumed", interruptedRunId: f.runId,
      wakeCommentId: f.openingId, commentId: f.openingId, wakeCommentIds: [f.openingId] });
    // A second Resume (or the run's end calling the same restart) adds nothing.
    await pause(f); await resume(f);
    await heartbeat.resumeAgentPauseTurnStops(f.companyId, f.agentId);
    await settled();
    expect((await answersOf(f, f.openingId)).map(run => run.id)).toEqual([answers[0]!.id]);
    // No other run answers it: the restart is the only other run that did not end cancelled, and it wrote the one comment.
    expect((await otherRuns(f)).filter(run => run.status !== "cancelled").map(run => run.id)).toEqual([answers[0]!.id]);
    const rest = await stored(f, { source: false });
    expect(rest.comments, "exactly one answering comment").toHaveLength(1);
    expect(rest.comments[0]!.createdByRunId).toBe(answers[0]!.id);
    expect(rest.finals, "exactly one final").toHaveLength(1);
    expect(rest.toolStarts).toEqual([]);
  }, 120_000);

  // Steering in the same window: Pi hands back a message steered into the stopped turn. Each message is
  // answered once: the opening by the restart, the steered one by the Pause's own hand-back.
  it("answers the opening and a message steered into the stopped turn once each", async () => {
    const c = await company();
    const steeredId = randomUUID();
    provider.next = recordedOrder(true);
    expect(await deliverConversationComments(db, c.chat, heartbeat.wakeup)).toBe("delivered");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, c.companyId));
    const f = { ...c, runId: run!.id };
    await waitForCondition("the opening's turn to be accepted", async () => (await stored(f, { source: true }))
      .events.some(event => event.type === "turn.accepted"), 30_000);
    await db.insert(issueComments).values({ id: steeredId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "and also STEERED", clientRequestId: randomUUID() });
    // The chat route's delivery while the turn is live, then the steer route's send into the live turn.
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await deliverSteeredMessage(db, { companyId: f.companyId, runId: f.runId, messageId: steeredId, message: "and also STEERED", identity: null });
    await report("steered delivered:", f, { [steeredId]: "STEERED" });
    // Steered into the live turn through the provider session, not queued as a run of its own.
    expect(provider.steered).toEqual([steeredId]);
    expect(await otherRuns(f)).toEqual([]);
    await pausedAfterAcceptance(f, { returned: true });
    await resume(f);
    await report("resumed (steered in the window):", f, { [steeredId]: "STEERED" });
    const opening = await answersOf(f, f.openingId);
    expect(opening, "the opening, once").toHaveLength(1);
    // The opening's restart does not take the steered message, which keeps exactly one owner.
    expect(queuedCommentIdsFromWakePayload({ _paperclipWakeContext: opening[0]!.contextSnapshot })).not.toContain(steeredId);
    const owners = [...(await answersOf(f, steeredId)).map(row => row.id),
      ...(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => !wake.runId && ["queued", "deferred_issue_execution"].includes(wake.status)
          && queuedCommentIdsFromWakePayload(wake.payload).includes(steeredId)).map(wake => wake.id)];
    expect(owners, "the steered message has exactly one owner").toHaveLength(1);
  }, 120_000);

  // Negative: the model answered before the stop (a delivered final and comment). The opening is never re-sent,
  // including on a second Resume.
  it("never re-sends an opening whose turn has a real answer, including on a second Resume", async () => {
    const f = await live(answeredBeforeStop);
    await pausedAfterAcceptance(f);
    const source = await stored(f, { source: true });
    expect(source.finals.map(event => event.item)).toEqual(expect.arrayContaining([expect.stringMatching(/:msg-1$/)]));
    expect(source.comments.length).toBeGreaterThanOrEqual(1);
    await resume(f);
    await report("resumed (real answer):", f);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
    await pause(f); await resume(f);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    const rest = await stored(f, { source: false });
    expect(rest.comments).toEqual([]);
    expect(rest.finals).toEqual([]);
  }, 120_000);

  // A tool had started before the interrupt was acknowledged. The proof requires that no tool ran, so the
  // opening is not carried: no restart carries it and no tool runs again. This is the same as the base, where the
  // opening is not answered after the Resume either (a known limit: the opening stays unanswered).
  it("does not carry an opening whose stopped turn had already started a tool", async () => {
    const f = await live(toolStarted);
    await pausedAfterAcceptance(f);
    expect((await stored(f, { source: true })).toolStarts).toHaveLength(1);
    await resume(f);
    await report("resumed (tool started):", f);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
    const rest = await stored(f, { source: false });
    expect(rest.toolStarts, "no tool runs again").toEqual([]);
    expect(rest.comments).toEqual([]);
  }, 120_000);

  // Negative: a person's own Stop in the same window (through the Stop route; its interrupt reaches the provider
  // and the turn ends the same way) is not a Pause. A later Pause and Resume carry nothing and replay nothing.
  it("keeps today's behaviour for a person's Stop in the same window", async () => {
    const f = await live(recordedOrder());
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: f.userId, companyIds: [f.companyId], source: "session", isInstanceAdmin: false };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const stopRequest = await request(app).post(`/api/heartbeat-runs/${f.runId}/cancel`).send({});
    expect(stopRequest.status).toBe(200);
    expect(provider.interrupts).toEqual([{ runId: f.runId, reason: "person_stop" }]);
    await waitForCondition("the stopped run to end", async () => (await runRow(f)).status !== "running", 30_000);
    await settled();
    expect(await runRow(f)).toMatchObject({ status: "succeeded", resultJson: { personStop: expect.any(Object) } });
    await pause(f);
    await resume(f);
    await report("person Stop, then Pause and Resume:", f);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    expect(await otherRuns(f)).toEqual([]);
  }, 120_000);

  // Stale owner: between the Resume's claim and the restart's admission a newer run of the task appeared.
  // The restart, re-checked under the issue lock, is not admitted with the carried opening; the control
  // (nothing newer) is admitted with it.
  it.each(["nothing newer", "a newer run"] as const)("re-checks the carried opening under the issue lock at admission (%s)", async shape => {
    const f = await live(recordedOrder());
    await pausedAfterAcceptance(f);
    await db.update(agents).set({ status: "idle", pausedAt: null, lifecycleState: "ready", lifecycleHolds: [], pauseReason: null })
      .where(eq(agents.id, f.agentId));
    // The Resume's claim, as it records the opening its restart carries.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ agentPauseResume: {
      claimedAt: new Date().toISOString(), carriedCommentIds: [f.openingId] } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    if (shape === "a newer run") await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
      invocationSource: "on_demand", nativeIssueId: f.issueId, contextSnapshot: { issueId: f.issueId }, createdAt: new Date(Date.now() + 1_000) });
    // The restart exactly as the Resume builds it.
    await heartbeat.wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "agent_pause_resumed",
      payload: { issueId: f.issueId, interruptedRunId: f.runId, commentId: f.openingId }, requestedByActorType: "system",
      requestedByActorId: "system", idempotencyKey: agentPauseResumeWakeKey(f.runId), contextSnapshot: { issueId: f.issueId,
        taskId: f.issueId, wakeReason: "agent_pause_resumed", source: "agent.pause_resume", interruptedRunId: f.runId,
        wakeCommentId: f.openingId, commentId: f.openingId, wakeCommentIds: [f.openingId] } });
    await settled();
    expect(await answersOf(f, f.openingId)).toHaveLength(shape === "a newer run" ? 0 : 1);
  }, 120_000);

  // Unchanged: a Pause before any provider turn saves the opening and the Resume sends it once. Run admission is
  // closed, so the opening's run stays queued and is marked live on its Runner by hand: no provider session exists
  // in this process, and the real interrupt answers that there is no turn.
  it("keeps today's behaviour for a Pause before any provider turn", async () => {
    closeProcessRunAdmission();
    const c = await company();
    expect(await deliverConversationComments(db, c.chat, heartbeat.wakeup)).toBe("delivered");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, c.companyId));
    const f = { ...c, runId: run!.id };
    const startedAt = new Date();
    await db.update(heartbeatRuns).set({ status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      nativeIssueId: f.issueId, runnerInstanceId: randomUUID(), contextSnapshot: { ...run!.contextSnapshot, conversationSessionGeneration: 0 },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ executionRunId: f.runId }).where(eq(issues.id, f.issueId));
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, phase: "observed" });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "native.process_start_requested", payload: {} });
    await pause(f);
    expect(provider.interrupts).toEqual([]);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    await resume(f);
    expect(await answersOf(f, f.openingId)).toHaveLength(1);
  }, 120_000);
});
