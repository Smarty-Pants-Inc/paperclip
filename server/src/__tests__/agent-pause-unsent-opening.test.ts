import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deliverConversationComments, settleConversationTurnForRun } from "../services/agent-conversations.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { agentPauseResumeWakeKey } from "../services/agent-pause-resume.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";

// The Pi session lives in the executor's process memory, which this test does not run. Only the turn
// interrupt is replaced, and only where a case names the answer the live session gives; every other call
// goes to the real function (which answers "no_turn": no session in this process).
const interrupt = vi.hoisted(() => ({ outcome: "real" as "real" | "lands" | "unconfirmed", calls: 0 }));
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => {
  const real = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return { ...real, interruptNativeTurn: async (input: Parameters<typeof real.interruptNativeTurn>[0]) => {
    interrupt.calls += 1;
    if (interrupt.outcome === "lands") return { turnId: "turn-1" };
    if (interrupt.outcome === "unconfirmed") return null;
    return real.interruptNativeTurn(input);
  } };
});

// An Agent Chat whose opening message's run is live on Pi. The controller has submitted the turn with the
// opening and the driver has accepted it (turn.submitted, turn.started, turn.accepted). The person pauses
// the agent from the Board; the turn acknowledges the interrupt, the provider's userMessage items follow,
// and Pi ends the turn with its own stop item (<turn>:stopped), which the run presents as its final reply.
// The run succeeds and the chat settles waiting on that reply. This is the recorded order of a dropped
// opening. The person then resumes. The steps call what production calls: the chat route's delivery, the
// agent lifecycle's pausing host step (the Pause's own stop of the agent's runs), the Stop route, the
// conversation settle, and on Resume the lifecycle's ready step, stranded recovery and the saved-receipt
// worker passes. Run admission is closed, so an admitted run stays queued and is read from its row: a run
// carrying the message is its answer.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("an agent Pause whose interrupt stops a chat opening's turn before any answer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let driver: ReturnType<typeof createLifecycleDriver>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agent-pause-unsent-opening-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    driver = createLifecycleDriver(db, {} as never);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });
  beforeEach(() => { interrupt.outcome = "real"; interrupt.calls = 0; });

  type Stage = "runner" | "accepted";
  async function seed(stage: Stage) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `U${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [chat] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with OPENING", clientRequestId: randomUUID() }).returning();
    expect(await deliverConversationComments(db, chat!, heartbeat.wakeup)).toBe("delivered");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    expect(run?.status).toBe("queued");
    // The run is live on Pi up to `stage`: the executor resolved it native, launched its Runner, and (for
    // "accepted") its one turn was submitted with the opening and accepted by the driver.
    const startedAt = new Date();
    await db.update(heartbeatRuns).set({ status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      nativeIssueId: issueId, runnerInstanceId: randomUUID(), contextSnapshot: { ...run!.contextSnapshot, conversationSessionGeneration: 0 },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, run!.id));
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
    // Its coordinator row, as runtime selection writes it for a native run.
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: run!.id, phase: "observed" });
    const f = { companyId, agentId, issueId, userId, chat: chat!, openingId: opening!.id, runId: run!.id };
    await events(f, [["native.process_start_requested"], ...(stage === "accepted" ? [
      ["turn.submitted", { text: "reply with OPENING", commentId: opening!.id }], ["turn.started", { status: "inProgress" }],
      ["turn.accepted", { turnId: "turn-1" }]] as const : [])]);
    return f;
  }
  type Chat = Awaited<ReturnType<typeof seed>>;

  /** Runner events of the run's turn, in order, in the protocol shape the transport records. */
  async function events(f: Chat, list: ReadonlyArray<readonly [string, Record<string, unknown>?, string?]>) {
    const ids: string[] = [];
    for (const [eventType, payload, itemId] of list) {
      const [run] = await db.select({ seq: heartbeatRuns.nextEventSeq }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const sourceEventId = randomUUID();
      const prpEvent = eventType.includes(".") && !eventType.startsWith("native.") ? { schema: "paperclip.prp.event.v3", schemaVersion: 3,
        sourceKind: "runner", runId: f.runId, eventType, sourceEventId, turnId: "turn-1", ...(itemId ? { itemId } : {}), payload: payload ?? {} } : null;
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: run!.seq ?? 1,
        eventType, stream: "system", level: "info", message: eventType, sourceEventId, protocolSchemaVersion: prpEvent ? 3 : null,
        payload: prpEvent ? { prpEvent } : {} });
      await db.update(heartbeatRuns).set({ nextEventSeq: (run!.seq ?? 1) + 1 }).where(eq(heartbeatRuns.id, f.runId));
      ids.push(sourceEventId);
    }
    return ids;
  }

  const agentRow = async (f: Chat) => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
  const runRow = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;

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
  /** Resume: the agent becomes ready, the lifecycle's ready step, then stranded recovery and worker passes 30 s apart. */
  async function resume(f: Chat) {
    await db.update(agents).set({ status: "idle", pausedAt: null, lifecycleState: "ready", lifecycleHolds: [], pauseReason: null })
      .where(eq(agents.id, f.agentId));
    await driver.onReady!(await agentRow(f));
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }

  /**
   * Stand-in for the Runner, executor and finalizer ending the turn the interrupt stopped (none runs here),
   * in the recorded order: the turn's interrupt acknowledgement, the provider's userMessage items, Pi's stop
   * item (<turn>:stopped) as the final reply, the turn completed, the run succeeded with that reply presented
   * as its comment. `realAnswer` adds a final reply of the model before the stop item; `returned` is the ids
   * Pi hands back (its pi_stop_returned_input notice), settled by the real hand-back. The chat then settles
   * through the real conversation settle.
   */
  async function turnEnds(f: Chat, options: { realAnswer?: boolean; returned?: string[]; stopReason?: string } = {}) {
    expect((await runRow(f)).status).toBe("running");
    if (options.realAnswer) await events(f, [["item.completed", { kind: "agentMessage", channel: "final", text: "Here is the answer." }, "turn-1:msg-1"]]);
    await events(f, [["item.completed", { kind: "interrupt_acknowledgement", reason: options.stopReason ?? "person_stop", status: "acknowledged",
      text: "Interrupt acknowledged." }, "turn-1:interrupt"],
      ["item.started", { kind: "userMessage", text: "", channel: null }, "turn-1:input:opening"],
      ["item.completed", { kind: "userMessage", text: "", channel: null }, "turn-1:input:opening"]]);
    if (options.returned?.length) await events(f, [["provider.notice.recorded", { category: "pi_stop_returned_input",
      details: [{ name: "returnedCommentIds", value: options.returned.join(",") }] }]]);
    const [stopItem] = await events(f, [["item.completed", { kind: "agentMessage", channel: "final", text: "Stopped." }, "turn-1:stopped"]]);
    await events(f, [["turn.completed", { status: "completed" }]]);
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, origin: "comment", body: "Stopped." }).returning();
    const presented = options.realAnswer
      ? (await db.select({ id: heartbeatRunEvents.sourceEventId }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId),
        sql`${heartbeatRunEvents.payload}#>>'{prpEvent,itemId}' = 'turn-1:msg-1'`)))[0]!.id! : stopItem!;
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1", commentAction: "create", chosenSource: "final_agent_message",
        commentId: reply!.id, sourceEventId: presented } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    if (options.returned?.length) await settleProviderReturnedStopInput(db, await runRow(f), options.returned);
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId)).toBe(true);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
  }

  /** Runs other than the stopped one that carry the comment: each is one answer of it. */
  async function answersOf(f: Chat, commentId: string) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).filter(run => run.id !== f.runId
      && run.status !== "cancelled" && queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot }).includes(commentId));
  }
  const otherRuns = async (f: Chat) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.runId);
  const chatState = async (f: Chat) => (await db.select({ state: issues.conversationState, status: issues.status }).from(issues)
    .where(eq(issues.id, f.issueId)))[0];
  async function report(label: string, f: Chat, other?: Record<string, string>) {
    const names: Record<string, string> = { [f.openingId]: "OPENING", ...other };
    const name = (ids: unknown) => (Array.isArray(ids) ? ids : []).map(id => names[String(id)] ?? String(id).slice(0, 8));
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    console.info(label, JSON.stringify({ interruptCalls: interrupt.calls, chat: await chatState(f),
      runs: runs.map(run => ({ id: run.id.slice(0, 8), source: run.id === f.runId, status: run.status,
        marks: Object.keys(run.resultJson ?? {}).filter(key => ["pauseTurnStop", "personStop", "pauseStop", "agentPauseResume"].includes(key)),
        carried: name((run.resultJson?.agentPauseResume as { carriedCommentIds?: unknown } | undefined)?.carriedCommentIds),
        reason: (run.contextSnapshot as { wakeReason?: string } | null)?.wakeReason,
        comments: name(queuedCommentIdsFromWakePayload({ _paperclipWakeContext: run.contextSnapshot })) })),
      wakes: wakes.map(wake => ({ status: wake.status, reason: wake.reason, key: wake.idempotencyKey?.slice(0, 24),
        comments: name(queuedCommentIdsFromWakePayload(wake.payload)),
        wait: (wake.payload as { executionWait?: { reason?: string } } | null)?.executionWait?.reason ?? null })) }));
  }

  /** The recorded order: Pause with the turn live after acceptance, the interrupt lands, the turn ends with its stop item. */
  async function pausedAfterAcceptance(f: Chat, options: Parameters<typeof turnEnds>[1] = {}) {
    interrupt.outcome = "lands";
    expect(await pause(f)).toEqual({ pending: "run_not_terminal" });
    expect(interrupt.calls).toBe(1);
    expect(await runRow(f)).toMatchObject({ status: "running", resultJson: { pauseTurnStop: expect.any(Object) } });
    await turnEnds(f, options);
    // The chat settles waiting on the stop item, unless a handed-back message is still owed.
    if (!options.returned?.length) expect(await chatState(f)).toEqual({ state: "waiting", status: "in_review" });
    expect(await hostStep(f)).toBe("complete");
  }

  // RED on the unfixed tree: the run succeeded with only the stop item, the chat settled waiting on it, and the
  // Resume's restart carried only the stopped run's id, so its admission skipped it: never answered.
  it("answers the opening exactly once after the Resume, in the recorded order (submitted, accepted, stop acknowledged, stop item, succeeded)", async () => {
    const f = await seedAndPause();
    async function seedAndPause() { const chat = await seed("accepted"); await pausedAfterAcceptance(chat); return chat; }
    // Never answered during the pause.
    expect(await answersOf(f, f.openingId)).toEqual([]);
    await resume(f);
    await report("resumed (recorded order):", f);
    const answers = await answersOf(f, f.openingId);
    expect(answers, "the opening must be answered exactly once after the Resume").toHaveLength(1);
    expect(answers[0]!.contextSnapshot).toMatchObject({ wakeReason: "agent_pause_resumed", interruptedRunId: f.runId,
      wakeCommentId: f.openingId, commentId: f.openingId, wakeCommentIds: [f.openingId] });
    // A second Resume (or the run's end calling the same restart) adds nothing.
    await resume(f);
    await heartbeat.resumeAgentPauseTurnStops(f.companyId, f.agentId);
    expect(await answersOf(f, f.openingId)).toHaveLength(1);
  }, 120_000);

  // Steering in the same window: Pi hands back a message steered into the stopped turn. Each message is
  // answered once: the opening by the restart, the steered one by the Pause's own hand-back.
  it("answers the opening and a message steered into the stopped turn once each", async () => {
    const f = await seed("accepted");
    const [steered] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "and also STEERED", clientRequestId: randomUUID() }).returning();
    // The chat route's delivery while the turn is live.
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("steered delivered:", f, { [steered!.id]: "STEERED" });
    await pausedAfterAcceptance(f, { returned: [steered!.id] });
    await resume(f);
    await report("resumed (steered in the window):", f, { [steered!.id]: "STEERED" });
    const opening = await answersOf(f, f.openingId);
    expect(opening, "the opening, once").toHaveLength(1);
    // The opening's restart comes first and does not take the steered message, which keeps exactly one owner.
    expect(queuedCommentIdsFromWakePayload({ _paperclipWakeContext: opening[0]!.contextSnapshot })).not.toContain(steered!.id);
    const owners = [...(await answersOf(f, steered!.id)).map(run => run.id),
      ...(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => !wake.runId && ["queued", "deferred_issue_execution"].includes(wake.status)
          && queuedCommentIdsFromWakePayload(wake.payload).includes(steered!.id)).map(wake => wake.id)];
    expect(owners, "the steered message has exactly one owner").toHaveLength(1);
  }, 120_000);

  // Negative: the model answered before the stop. The opening is not carried and not replayed.
  it("does not carry or replay an opening the run answered before the stop", async () => {
    const f = await seed("accepted");
    await pausedAfterAcceptance(f, { realAnswer: true });
    await resume(f);
    await report("resumed (real answer):", f);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    expect((await runRow(f)).resultJson?.agentPauseResume as Record<string, unknown> | undefined)
      .not.toMatchObject({ carriedCommentIds: expect.anything() });
  }, 120_000);

  // Negative: a person's own Stop in the same window (through the Stop route; its interrupt lands and the turn
  // ends the same way) is not a Pause. A later Pause and Resume carry nothing and replay nothing.
  it("keeps today's behaviour for a person's Stop in the same window", async () => {
    const f = await seed("accepted");
    interrupt.outcome = "lands";
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: f.userId, companyIds: [f.companyId], source: "session", isInstanceAdmin: false };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const stopped = await request(app).post(`/api/heartbeat-runs/${f.runId}/cancel`).send({});
    expect(stopped.status).toBe(200);
    await turnEnds(f);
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
    const f = await seed("accepted");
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
    expect(await answersOf(f, f.openingId)).toHaveLength(shape === "a newer run" ? 0 : 1);
  }, 120_000);

  // Unchanged: a Pause before any provider turn (a Runner only) saves the opening and the Resume sends it once.
  it("keeps today's behaviour for a Pause before any provider turn", async () => {
    const f = await seed("runner");
    await pause(f);
    expect(interrupt.calls).toBe(1);
    expect(await answersOf(f, f.openingId)).toEqual([]);
    await resume(f);
    expect(await answersOf(f, f.openingId)).toHaveLength(1);
  }, 120_000);
});
