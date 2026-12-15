// test-budget:allow-standalone-db: fork-only caught RED; the owning suites (issue-tree-control-service.test.ts, issue-tree-control-routes.test.ts) are upstream files that fork cases may not extend
// Fork-only. A task Pause (a subtree pause hold) that finds a live Pi turn ends only that turn, through
// Stop's interrupt (pause-turn-before-cancel.ts). The run finishes through its result, and Pi's turn-stop
// note "Stopped." is saved as its reply. That note marks the stop; it does not answer the person's message
// the stopped turn was working on. The Resume restarts that work (issue-tree-resume.ts), so the message
// must still be owed after the Pause and must go with the restart.
//
// The hold, its release, the Resume's restart and the owed-input read are the production code on a real
// database. Pi and the runner are outside this process: the run's end is saved as the server stored it
// for a filmed Pause (run, its marks, the turn-stop event and the "Stopped." reply).
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { resumePauseInterruptedWork } from "./issue-tree-resume.js";
import { conversationOwedInputs, unansweredHandedInputs } from "./conversation-owed-input.js";
import { returnWakeComments, settleProviderReturnedStopInput } from "./person-stop-before-turn.js";
import { stopTaskPauseTurn } from "./pause-turn-before-cancel.js";
import { heartbeatService } from "./heartbeat.js";
import { resumeConversationForReset } from "./agent-conversations.js";
import { settleCancelledLegacyPreparation } from "./legacy-execution-recovery.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";
import { nativeFinalReplyKey } from "./heartbeat-run-summary.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { buildPaperclipWakePayload } from "./heartbeat/run-preparation.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import express from "express";
import request from "supertest";
import { errorHandler } from "../middleware/index.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { deliverPendingPauseResumes } from "./issue-tree-resume.js";

const support = await getEmbeddedPostgresTestSupport();

/** Who ended the turn: a task Pause; a person's Stop; a person's Stop that a task Pause then joined; an agent Pause. */
type Stop = "task_pause" | "person_stop" | "stop_then_pause" | "agent_pause";

describe.skipIf(!support.supported)("a task Pause's turn-stop note is not the answer to the stopped message", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-stop-notice-");
    db = createDb(database.connectionString);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task (or a chat) whose agent is running message #1 as a live Pi turn. With `answeredBefore`, an earlier
   * message #0 was already answered by an earlier run; with `beforeFirstTurn`, no turn has begun yet. */
  async function seedRunningTurn(input: { chat: boolean; answeredBefore?: boolean; beforeFirstTurn?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), wakeId = randomUUID(), first = randomUUID(), turnId = randomUUID();
    // #1 is sent a little before now; the Pause and everything after it happen at the real clock, after the hold exists.
    const t0 = new Date(Date.now() - 60_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: t0, updatedAt: t0 });
    await db.insert(companies).values({ id: companyId, name: "Paused turn", issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    // A run stopped before its first turn is shown with a process agent, whose cancelled preparation settles at once
    // (a runner agent's waits for workspace reconciliation first, which the restart then waits for).
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", role: "engineer", status: "running",
      ...(input.beforeFirstTurn ? { adapterType: "process" } : { adapterType: "paperclip_runner",
        adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }),
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST a long command", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId,
      ...(input.chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
    const earlier = input.answeredBefore ? await answeredEarlier({ companyId, agentId, issueId, userId, at, chat: input.chat }) : null;
    await db.insert(issueComments).values({ id: first, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "#1: run sleep 45; echo ONE, then reply with the output.", clientRequestId: randomUUID(), createdAt: at(0), updatedAt: at(0) });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "issue", triggerDetail: "comment",
      reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `conversation-comment:${first}`, payload: { issueId, commentId: first,
        _paperclipWakeContext: { issueId, wakeCommentId: first, wakeCommentIds: [first] } }, createdAt: at(50), updatedAt: at(50) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "automation",
      // Before its first turn the run is still preparing; it has not been handed to Pi yet.
      ...(input.beforeFirstTurn ? { runtimeMode: "legacy", executionStage: "preparing" } : { runtimeMode: "native",
        runtimeModeResolvedAt: at(200), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }),
      ...(input.beforeFirstTurn ? {} : { nativeIssueId: issueId }), wakeupRequestId: wakeId, responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: first, wakeCommentIds: [first],
        ...(input.chat ? { conversationSessionGeneration: 0 } : {}) },
      createdAt: at(100), startedAt: at(200) });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: at(200) }).where(eq(issues.id, issueId));
    if (!input.beforeFirstTurn) await db.insert(heartbeatRunEvents).values(prpEvent({ companyId, agentId, runId, seq: 1, turnId,
      eventType: "turn.started", payload: { status: "inProgress" }, createdAt: at(15_000) }));
    return { companyId, agentId, issueId, userId, runId, first, turnId, t0, at, earlier };
  }
  type Turn = Awaited<ReturnType<typeof seedRunningTurn>>;

  /** Message #0 and the earlier run that answered it with its one presented reply. */
  async function answeredEarlier(input: { companyId: string; agentId: string; issueId: string; userId: string;
    at: (ms: number) => Date; chat: boolean }) {
    const { companyId, agentId, issueId, userId, at } = input;
    const message = randomUUID(), runId = randomUUID();
    await db.insert(issueComments).values({ id: message, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "#0: reply ZERO.", clientRequestId: randomUUID(), createdAt: at(-30_000), updatedAt: at(-30_000) });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "issue", triggerDetail: "comment",
      reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `conversation-comment:${message}`, payload: { issueId, commentId: message,
        _paperclipWakeContext: { issueId, wakeCommentId: message, wakeCommentIds: [message] } },
      createdAt: at(-29_900), updatedAt: at(-29_900) }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", invocationSource: "automation",
      runtimeMode: "native", nativeIssueId: issueId, wakeupRequestId: wake!.id, responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: message, wakeCommentIds: [message],
        ...(input.chat ? { conversationSessionGeneration: 0 } : {}) },
      createdAt: at(-29_800), startedAt: at(-29_700), finishedAt: at(-20_000) });
    const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      createdByRunId: runId, body: "ZERO", createdAt: at(-20_100), updatedAt: at(-20_100) }).returning();
    await db.update(heartbeatRuns).set({ issueCommentStatus: "satisfied", issueCommentSatisfiedByCommentId: reply!.id,
      resultJson: { presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentId: reply!.id,
        chosenSource: "final_agent_message", commentAction: "create" } } }).where(eq(heartbeatRuns.id, runId));
    return message;
  }

  function prpEvent(input: { companyId: string; agentId: string; runId: string; seq: number; turnId: string; eventType: string;
    itemId?: string; payload: Record<string, unknown>; createdAt: Date }) {
    const sourceEventId = `runner-instance:${input.runId}:${input.seq}`;
    return { companyId: input.companyId, agentId: input.agentId, runId: input.runId, seq: input.seq, eventType: input.eventType,
      sourceInstanceId: "runner-instance", sourceEventId, sourceSeq: input.seq, protocolSchemaVersion: 1, createdAt: input.createdAt,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: input.eventType, sourceKind: "runner",
        sourceEventId, runId: input.runId, turnId: input.turnId, ...(input.itemId ? { itemId: input.itemId } : {}), payload: input.payload } } };
  }

  /** The person sends #2 while #1 runs. */
  async function sendSecond(f: Turn) {
    const second = randomUUID();
    await db.insert(issueComments).values({ id: second, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "#2: also reply TWO.", clientRequestId: randomUUID(), createdAt: f.at(27_000), updatedAt: f.at(27_000) });
    return second;
  }

  /** The person's task Pause ("More task actions, Pause work"): the production hold, as the board route creates it. */
  async function pauseTask(f: Turn) {
    const tree = issueTreeControlService(db);
    const { hold } = await tree.createHold(f.companyId, f.issueId, {
      mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" },
      actor: { actorType: "user", actorId: f.userId, userId: f.userId },
    });
    await tree.cancelUnclaimedWakeupsForTree(f.companyId, f.issueId, "Cancelled because an active subtree pause hold was created");
    return hold.id;
  }

  /** The person's #2, saved with the wake the queue keeps for it behind the running #1. */
  async function sendSecondWaiting(f: Turn) {
    const second = await sendSecond(f);
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.userId, requestedAt: f.at(27_050), idempotencyKey: `issue-comment:${second}`,
      payload: { issueId: f.issueId, commentId: second, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        source: "issue.comment", wakeReason: "issue_commented", commentId: second, wakeCommentId: second, wakeCommentIds: [second] } } });
    return second;
  }

  /**
   * The stopped turn's end, as the server stored it for a filmed task Pause: the marks the stop
   * wrote, Pi's interrupt acknowledgement, its final "Stopped." item, the run succeeded, and that item saved as
   * the run's reply. `stop` names who stopped the turn; `partial` is an answer the stop cut; `handedBack` are
   * steered messages Pi had not taken in.
   */
  async function endStoppedTurn(f: Turn, input: { stop: Stop; holdId?: string; partial?: string; handedBack?: string[] }) {
    const now = Date.now(), after = (ms: number) => new Date(now + ms);
    const stoppedAt = after(0), endedAt = after(50);
    const itemId = input.partial ? `${f.turnId}:m1:b0` : `${f.turnId}:stopped`;
    const text = input.partial ? `${input.partial}\n\nStopped.` : "Stopped.";
    const stopEvent = prpEvent({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 3, turnId: f.turnId,
      eventType: "item.completed", itemId, createdAt: after(20),
      payload: { item: { id: itemId, type: "agentMessage", phase: "final_answer", status: "completed", channel: "final" },
        kind: "agentMessage", text, channel: "final", providerPhase: "final_answer" } });
    await db.insert(heartbeatRunEvents).values([
      prpEvent({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 2, turnId: f.turnId, eventType: "item.completed",
        itemId: `${f.turnId}:interrupt:1`, createdAt: after(10),
        payload: { kind: "interrupt_acknowledgement", reason: "person_stop", status: "acknowledged" } }),
      stopEvent,
      prpEvent({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 4, turnId: f.turnId, eventType: "turn.completed",
        createdAt: after(30), payload: { error: null, status: "completed" } }),
    ]);
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, onBehalfOfUserId: f.userId, createdByRunId: f.runId, body: text,
      clientRequestId: nativeFinalReplyKey(f.runId, itemId), createdAt: after(60), updatedAt: after(60) }).returning();
    const personStop = { requestedAt: stoppedAt.toISOString(), userId: f.userId,
      interrupt: { state: "acknowledged", turnId: f.turnId, attemptId: randomUUID(), companyId: f.companyId,
        dispatchedAt: after(5).toISOString(), settledAt: after(10).toISOString() } };
    // A Pause that finds a person's Stop already ending the turn marks the run and keeps that Stop's first press.
    const pressedBefore = { ...personStop, requestedAt: after(-500).toISOString() };
    const marks = input.stop === "task_pause"
      ? { personStop, treeHoldTurnStop: { holdId: input.holdId, stoppedAt: stoppedAt.toISOString() } }
      : input.stop === "stop_then_pause"
        ? { personStop: pressedBefore, treeHoldTurnStop: { holdId: input.holdId, stoppedAt: stoppedAt.toISOString() } }
        : input.stop === "person_stop" ? { personStop } : { pauseTurnStop: { requestedAt: stoppedAt.toISOString() } };
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: endedAt, livenessState: "advanced",
      issueCommentStatus: "satisfied", issueCommentSatisfiedByCommentId: reply!.id,
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ ...marks, stopReason: "completed",
        presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentId: reply!.id,
          reasonCodes: ["latest_non_empty_completed_final_agent_message", "resolved_response_materialized"],
          chosenSource: "final_agent_message", commentAction: "create", sourceEventId: stopEvent.sourceEventId,
          resolverVersion: "2", activityDisposition: "collapse" } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    // Pi hands back the steers it had not taken in; the production settle holds them on the run for the Resume.
    if (input.handedBack) await settleProviderReturnedStopInput(db,
      (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!, input.handedBack);
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    return reply!;
  }

  /** The person's Resume: the production release and the restart pass the board route runs after it. */
  async function resumeTask(f: Turn, holdId: string) {
    const actor = { actorType: "user" as const, actorId: f.userId };
    await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, holdId, { actor: { ...actor, userId: f.userId } });
    expect(await resumePass(f, actor, holdId)).toEqual([]);
    return restarts(f);
  }

  /** The release route's resume pass, with the production queue (admission closed, so a run stays queued). */
  const resumePass = (f: Turn, actor: { actorType: "user" | "system"; actorId: string }, holdId?: string) =>
    resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.issueId], actor,
      ...(holdId ? { suppressedByHoldId: holdId } : {}), rootIssueId: f.issueId,
      wakeup: (agentId, opts) => heartbeatService(db).wakeup(agentId, opts) });

  /** The Resume's saved restart wakes, each with the run the queue made for it. */
  async function restarts(f: Turn) {
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.reason, "issue_tree_resumed")));
    return Promise.all(wakes.map(async wake => {
      const [run] = wake.runId ? await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId)) : [];
      return { ...wake, run: run ?? null, contextSnapshot: (run?.contextSnapshot ?? {}) as Record<string, unknown> };
    }));
  }

  const ownedIds = async (f: Turn, ids: string[]) => unansweredHandedInputs(db, f.companyId, f.issueId, ids);

  describe("seam 1: the Resume restarts the stopped work with the message it was working on", () => {
    for (const chat of [false, true]) {
      it(`carries #1, the stopped turn's own message, on the restart's one wake (${chat ? "chat" : "ordinary task"})`, async () => {
        const f = await seedRunningTurn({ chat });
        // #2 is sent while #1 runs, as in the film; carrying #2 itself is the hold's own wake carry.
        const second = await sendSecond(f);
        const holdId = await pauseTask(f);
        await endStoppedTurn(f, { stop: "task_pause", holdId });
        const wakes = await resumeTask(f, holdId);
        expect(wakes.map(wake => wake.reason)).toEqual(["issue_tree_resumed"]);
        expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload), "the stopped turn's own message goes with the restart")
          .toContain(f.first);
        expect(wakes[0]!.contextSnapshot.wakeCommentIds).toContain(f.first);
        // What the restarted run is told, by the production wake builder and prompt renderer.
        const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
        const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId,
          contextSnapshot: wakes[0]!.contextSnapshot, issueSummary: issue! });
        for (const resumedSession of [false, true]) {
          const prompt = renderPaperclipWakePrompt(payload, { resumedSession });
          const told = prompt.split("\n").find(line => line.includes("are still unanswered"));
          expect(told, "the restarted run is told #1 is still unanswered").toContain(f.first);
          expect(told).not.toContain(second);
        }
      }, 60_000);
    }

    it("also carries a message Pi had taken into the stopped turn", async () => {
      const f = await seedRunningTurn({ chat: true });
      const second = await sendSecond(f);
      // #2 was steered into the live turn and Pi acknowledged it, so it was that turn's input too.
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [second]: { status: "acknowledged" } } } })
        .where(eq(heartbeatRuns.id, f.runId));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(await ownedIds(f, [f.first, second])).toEqual([f.first, second]);
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first, second]);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first, second]);
    }, 60_000);

    // Pinned on purpose: a mid-turn note that may have answered #1 is not an answer (its presented reply is the Pause's
    // note), so the restart carries #1 again with #2. A second, shorter reply is the safer error; never none.
    it("carries #1 again with #2 when the run had answered #1 in a mid-turn note before the Pause, on a task", async () => {
      const f = await seedRunningTurn({ chat: false });
      await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, onBehalfOfUserId: f.userId, createdByRunId: f.runId, body: "ONE",
        clientRequestId: randomUUID(), createdAt: f.at(20_000), updatedAt: f.at(20_000) });
      const second = await sendSecond(f);
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [second]: { status: "acknowledged" } } } })
        .where(eq(heartbeatRuns.id, f.runId));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first, second]);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first, second]);
    }, 60_000);

    it("carries #1 past a reply from a run that only had it in its history", async () => {
      const f = await seedRunningTurn({ chat: false });
      // Just before #1's own run, a run the person started with no message as input posted a reply: it could only
      // have read #1 in the task history, which is not handling it.
      const [asked] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
        triggerDetail: "manual", reason: "manual", status: "completed", requestedByActorType: "user", requestedByActorId: f.userId,
        payload: { issueId: f.issueId }, createdAt: f.at(60), updatedAt: f.at(60) }).returning();
      const readerId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: readerId, companyId: f.companyId, agentId: f.agentId, status: "succeeded",
        invocationSource: "on_demand", nativeIssueId: f.issueId, wakeupRequestId: asked!.id, contextSnapshot: { issueId: f.issueId },
        createdAt: f.at(70), startedAt: f.at(70), finishedAt: f.at(90) });
      await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId,
        createdByRunId: readerId, body: "Looked at the thread.", createdAt: f.at(80), updatedAt: f.at(80) });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds, "a history read does not settle #1").toEqual([f.first]);
    }, 60_000);

    it("carries #1 past a progress note the stopped run had posted", async () => {
      const f = await seedRunningTurn({ chat: true });
      const [note] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: f.runId, body: "Running the command now.", createdAt: f.at(20_000),
        updatedAt: f.at(20_000) }).returning();
      await db.update(heartbeatRuns).set({ resultJson: { semanticToolReceipts: { "progress-1": { operationId: "report_progress",
        result: { commentId: note!.id } } } } }).where(eq(heartbeatRuns.id, f.runId));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(await ownedIds(f, [f.first])).toEqual([f.first]);
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first]);
    }, 60_000);

    /** The board route's Pause of a run that has not begun its first turn: the run is cancelled, then its
     * executor unwinds and settles its preparation (heartbeat.ts). */
    async function pauseBeforeFirstTurn(f: Turn) {
      const holdId = await pauseTask(f);
      expect(await stopTaskPauseTurn(db, f.runId, f.userId, holdId)).toBe(false);
      await heartbeatService(db).cancelRun(f.runId, "Cancelled by a user's subtree pause",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      const [cancelled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      await settleCancelledLegacyPreparation(db, { run: cancelled!, providerDispatchStarted: false });
      return holdId;
    }

    it("carries #1 when the Pause cancelled its run before the first turn", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      const holdId = await pauseBeforeFirstTurn(f);
      const wakes = await resumeTask(f, holdId);
      expect(wakes.map(wake => wake.reason)).toEqual(["issue_tree_resumed"]);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
    }, 60_000);

    it("does not carry #1 a person's Stop had already sent back to the input box", async () => {
      const f = await seedRunningTurn({ chat: true, beforeFirstTurn: true });
      const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      // The person's Stop before the first turn hands #1 back to their input box (person-stop-before-turn.ts).
      await returnWakeComments(db, running!, { pressedAt: new Date().toISOString(), userId: f.userId });
      const holdId = await pauseBeforeFirstTurn(f);
      const wakes = await resumeTask(f, holdId);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))).not.toContain(f.first);
      expect(await ownedIds(f, [f.first])).toEqual([]);
    }, 60_000);

    it("does not carry #1 when a later run already received it", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      const holdId = await pauseBeforeFirstTurn(f);
      // Another run took #1 before the Resume, so the cancelled run's work is no longer the task's latest.
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "queued",
        invocationSource: "on_demand", contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: f.first,
          wakeCommentIds: [f.first] } });
      const wakes = await resumeTask(f, holdId);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(id => id === f.first)).toEqual([]);
    }, 60_000);

    it("carries #1 once on an ordinary task while #2 waits in the queue at the Pause", async () => {
      const f = await seedRunningTurn({ chat: false });
      const second = await sendSecondWaiting(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(wakes).toHaveLength(1);
      const ids = queuedCommentIdsFromWakePayload(wakes[0]!.payload);
      expect(ids[0], "the stopped turn's own message leads the one restart").toBe(f.first);
      expect(new Set(ids).size).toBe(ids.length);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first]);
      // #2's own wake is the base's to keep for the Resume. Whatever holds it, no two live wakes or runs carry it.
      const wakesWithSecond = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => ["queued", "deferred_issue_execution", "claimed", "completed"].includes(wake.status)
          && queuedCommentIdsFromWakePayload(wake.payload).includes(second));
      expect(wakesWithSecond.length).toBeLessThanOrEqual(1);
    }, 60_000);

    it("carries the input of a queued run the Pause cancelled before it started", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      // Still queued when the Pause lands: never started, no turn, no process.
      await db.update(heartbeatRuns).set({ status: "queued", startedAt: null, executionStage: null })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(agentWakeupRequests).set({ status: "queued" }).where(eq(agentWakeupRequests.runId, f.runId));
      const holdId = await pauseTask(f);
      expect(await stopTaskPauseTurn(db, f.runId, f.userId, holdId)).toBe(false);
      await heartbeatService(db).cancelRun(f.runId, "Cancelled by a user's subtree pause",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      const wakes = await resumeTask(f, holdId);
      expect(wakes.map(wake => wake.reason)).toEqual(["issue_tree_resumed"]);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first]);
    }, 60_000);

    it("carries #1 of a queued run that lost its principal when its controller was lost", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      // Put back in the queue after its controller was lost (heartbeat/queue.ts): no responsible user until it starts again.
      await db.update(heartbeatRuns).set({ status: "queued", startedAt: null, executionStage: null, responsibleUserId: null })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(agentWakeupRequests).set({ status: "queued" }).where(eq(agentWakeupRequests.runId, f.runId));
      const holdId = await pauseTask(f);
      await heartbeatService(db).cancelRun(f.runId, "Cancelled by a user's subtree pause",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload), "the one person's #1").toEqual([f.first]);
      expect(wakes[0]!.run?.responsibleUserId).toBe(f.userId);
    }, 60_000);

    it("does not carry a handed-back message deleted during the Pause", async () => {
      const f = await seedRunningTurn({ chat: true });
      const second = await sendSecond(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId, handedBack: [second] });
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, second));
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
    }, 60_000);

    it("carries each message once when Pi's hand-back also names the stopped turn's own message", async () => {
      const f = await seedRunningTurn({ chat: true });
      const second = await sendSecond(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({
        treeHoldReturned: [second, f.first] })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first, second]);
    }, 60_000);

    it("carries nothing a /new put aside during the Pause", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      // The person starts a new conversation; /new releases the Pause without restarting the stopped turn.
      const [reset] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: f.userId, body: "/new", clientRequestId: randomUUID() }).returning();
      await resumeConversationForReset(db, reset!);
      // A later resume pass for the task (the stopped run's end, or the sweep) still finds the interrupted run.
      expect(await resumePass(f, { actorType: "system", actorId: "system" })).toEqual([]);
      const wakes = await restarts(f);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))).toEqual([]);
      expect(wakes.flatMap(wake => (wake.contextSnapshot.carriedQuestionCommentIds as string[] | undefined) ?? [])).toEqual([]);
      void holdId;
    }, 60_000);

    it("does not carry #1 the person had stopped before the Pause joined", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "stop_then_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))).not.toContain(f.first);
      expect(wakes.flatMap(wake => (wake.contextSnapshot.carriedQuestionCommentIds as string[] | undefined) ?? [])).toEqual([]);
    }, 60_000);

    it("does not carry a message an earlier run already answered", async () => {
      const f = await seedRunningTurn({ chat: true, answeredBefore: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(wakes).toHaveLength(1);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).not.toContain(f.earlier);
    }, 60_000);
  });

  describe("seam 2: a chat still owes the message after the Pause", () => {
    it("owes #1 when the Pause's \"Stopped.\" is the stopped run's only reply", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      const stopped = await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(stopped.body).toBe("Stopped.");
      const owed = await conversationOwedInputs(db, f.companyId, [f.issueId]);
      expect(owed.get(f.issueId)?.commentId, "\"Stopped.\" must not count as #1's answer").toBe(f.first);
    }, 60_000);

    it("owes both #1 and #2 after the Pause, read per message as handed inputs are", async () => {
      const f = await seedRunningTurn({ chat: true });
      const second = await sendSecond(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(await ownedIds(f, [f.first, second])).toEqual([f.first, second]);
    }, 60_000);

    it("owes #1 when the Pause cut a partial answer", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      const stopped = await endStoppedTurn(f, { stop: "task_pause", holdId, partial: "Running the command now." });
      expect(stopped.body).toBe("Running the command now.\n\nStopped.");
      expect(await ownedIds(f, [f.first])).toEqual([f.first]);
    }, 60_000);

    it("is answered once by the restarted run's one reply", async () => {
      const f = await seedRunningTurn({ chat: true });
      // #2 was steered into the live turn; Pi had not taken it in, so the stop hands it back.
      const second = await sendSecond(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId, handedBack: [second] });
      // The restart's one wake and its queued run; that run answers both messages in one reply.
      const [sent] = await resumeTask(f, holdId);
      const resumedRunId = sent!.run!.id;
      await db.update(heartbeatRuns).set({ status: "succeeded", runtimeMode: "native", nativeIssueId: f.issueId,
        startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, resumedRunId));
      const [answer] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: resumedRunId, body: "ONE\nTWO", createdAt: new Date(), updatedAt: new Date() })
        .returning();
      await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { commentId: answer!.id } } })
        .where(eq(heartbeatRuns.id, resumedRunId));
      expect(await ownedIds(f, [f.first, second]), "the one reply answers both").toEqual([]);
      expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
      expect(queuedCommentIdsFromWakePayload(sent!.payload), "both messages, each once, in saved order").toEqual([f.first, second]);
    }, 60_000);
  });

  describe("only the interrupted run's own principal's direct messages", () => {
    /** The messages saved to wait behind the task's run: who asked, and which messages. */
    const savedFor = async (f: Turn) => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .map(wake => ({ by: wake.requestedByActorId, ids: queuedCommentIdsFromWakePayload(wake.payload) }));
    /** Another member of the task's company. */
    async function otherPerson(f: Turn) {
      const userId = `user-${randomUUID()}`;
      await db.insert(authUsers).values({ id: userId, name: "Another person", email: `${userId}@example.test`,
        createdAt: f.t0, updatedAt: f.t0 });
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userId,
        status: "active", membershipRole: "member" });
      return userId;
    }

    it("does not restart another person's message under the operator who interrupted to send it", async () => {
      const f = await seedRunningTurn({ chat: false });
      // #1 is B's queued message. The operator (the task's person) pressed Interrupt to send it now, so the run is theirs.
      const b = await otherPerson(f);
      await db.update(issueComments).set({ authorUserId: b }).where(eq(issueComments.id, f.first));
      await db.update(agentWakeupRequests).set({ idempotencyKey: `queued-comment-interrupt:${randomUUID()}` })
        .where(eq(agentWakeupRequests.runId, f.runId));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(wakes).toHaveLength(1);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload), "B's message is not batched under another authority")
        .not.toContain(f.first);
      expect(wakes[0]!.run?.responsibleUserId, "the restart keeps the interrupted run's principal").toBe(f.userId);
      // The run received B's message; its session has it, so nothing saves it again to be answered twice.
      expect(await savedFor(f), "not saved a second time").toEqual([]);
    }, 60_000);

    it("carries the run's own person's message, not another person's steer it took in", async () => {
      const f = await seedRunningTurn({ chat: false });
      const d = await otherPerson(f);
      const steer = await sendSecond(f);
      await db.update(issueComments).set({ authorUserId: d }).where(eq(issueComments.id, steer));
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [steer]: { status: "acknowledged" } } } })
        .where(eq(heartbeatRuns.id, f.runId));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const wakes = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload), "one person per restart").toEqual([f.first]);
      expect(wakes[0]!.contextSnapshot.carriedQuestionCommentIds).toEqual([f.first]);
      expect(wakes[0]!.run?.responsibleUserId).toBe(f.userId);
      expect(await savedFor(f), "the steer the run took in is not saved a second time").toEqual([]);
    }, 60_000);

    it("gives another person's handed-back steer its own saved message, run under them after the restart", async () => {
      const f = await seedRunningTurn({ chat: false });
      const b = await otherPerson(f);
      const steer = await sendSecond(f);
      await db.update(issueComments).set({ authorUserId: b }).where(eq(issueComments.id, steer));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId, handedBack: [steer] });
      const [restart] = await resumeTask(f, holdId);
      expect(queuedCommentIdsFromWakePayload(restart!.payload), "the restart is the run's own person's").toEqual([f.first]);
      expect(await savedFor(f), "B's steer waits as B's own message").toEqual([{ by: b, ids: [steer] }]);
      // Another pass and sweep save it no second time.
      await resumePass(f, { actorType: "system", actorId: "system" });
      await deliverPendingPauseResumes(db, (id, opts) => heartbeatService(db).wakeup(id, opts), new Date(Date.now() + 240_000));
      expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).length).toBe(1);
      // The restart's run ends; B's message then runs on its own, under B.
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, restart!.run!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
      const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")));
      expect(queued.map(run => [queuedCommentIdsFromRunContext(run.contextSnapshot ?? {}), run.responsibleUserId]),
        "answered once, under B").toEqual([[[steer], b]]);
    }, 60_000);

    it("carries no channel's message, received or handed back, and does not re-wake it as a plain person's message", async () => {
      const f = await seedRunningTurn({ chat: false });
      // An automatic review posted through a channel, under the person's name, was the run's input.
      await db.update(issueComments).set({ metadata: { version: 1, sections: [], sourceChannel: "github" } }).where(eq(issueComments.id, f.first));
      // A message with a channel's sender section, which Pi handed back.
      const returned = await sendSecond(f);
      await db.update(issueComments).set({ metadata: { version: 1, sections: [{ title: "GitHub sender",
        rows: [{ type: "key_value", label: "Provider ID", value: "12345" }] }] } }).where(eq(issueComments.id, returned));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId, handedBack: [returned] });
      const wakes = await resumeTask(f, holdId);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))).toEqual([]);
      expect(wakes.flatMap(wake => (wake.contextSnapshot.carriedQuestionCommentIds as string[] | undefined) ?? [])).toEqual([]);
      // A channel's message is re-admitted only through its channel's own re-authorization, never as a plain wake.
      expect(await savedFor(f)).toEqual([]);
    }, 60_000);
  });

  describe("stacked holds, a joined Stop, and the board's own release", () => {
    /** The production queue, as the release route and the sweep use it. */
    const wakeup = (agentId: string, opts: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>[1]) =>
      heartbeatService(db).wakeup(agentId, opts);
    /** Saved restart wakes for the stopped run, by status, with their runs. */
    async function restartReceipts(f: Turn) {
      return db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${f.runId}`)));
    }

    it("restarts #1 exactly once when the agent was paused too and is resumed after the task", async () => {
      const f = await seedRunningTurn({ chat: false });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      // The person also pauses the agent, then resumes the task first and the agent after.
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
      await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, holdId,
        { actor: { actorType: "user", actorId: f.userId, userId: f.userId } });
      // The paused agent refuses the restart; the claim stays pending, and nothing is saved as a person's message.
      const refused = await resumePass(f, { actorType: "user", actorId: f.userId }, holdId);
      expect(refused.map(failure => failure.issueId), "the paused agent refuses the restart").toEqual([f.issueId]);
      expect((await restartReceipts(f)).filter(r => r.status !== "skipped").map(r => [r.status, r.requestedByActorType]),
        "nothing is saved as a person's message while the agent is paused").toEqual([]);
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      // The agent's resume releases saved messages, and the sweep finishes owed restarts.
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
      const receipts = await restartReceipts(f);
      const live = receipts.filter(r => r.runId && r.status !== "cancelled" && r.status !== "skipped");
      expect(live, "one live restart, not consumed as a delivered person message").toHaveLength(1);
      expect(receipts.filter(r => r.status === "cancelled")).toEqual([]);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, live[0]!.runId!));
      expect(run!.contextSnapshot?.carriedQuestionCommentIds).toEqual([f.first]);
      // Keyed: another release pass and sweep add no second restart.
      expect(await resumePass(f, { actorType: "system", actorId: "system" })).toEqual([]);
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 240_000));
      expect((await restartReceipts(f)).filter(r => r.status !== "skipped")).toHaveLength(1);
    }, 60_000);

    /** #1's turn stopped by a task Pause with the agent paused too, the task resumed first, then #2 sent by `author`
     * while the agent is still paused. The agent's resume releases #2 first; the restart sweep comes after. */
    async function drainSecondFirst(f: Turn, author: string, newerTookFirst = false, newerRunning = false) {
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
      await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, holdId,
        { actor: { actorType: "user", actorId: f.userId, userId: f.userId } });
      await resumePass(f, { actorType: "user", actorId: f.userId }, holdId);
      // #2 on the reopened task, by the comment route's wake; the paused agent's queue saves it.
      const second = randomUUID();
      await db.insert(issueComments).values({ id: second, companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: author, body: "#2: also reply TWO.", clientRequestId: randomUUID() });
      await wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: second, mutation: "comment" }, requestedByActorType: "user",
        requestedByActorId: author, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: second,
          wakeCommentId: second, source: "issue.comment", wakeReason: "issue_commented" } }).catch(() => null);
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
      // #2's run has already started when the sweep comes.
      if (newerRunning) {
        const [newer] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(and(
          eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"))).returning();
        await db.update(issues).set({ executionRunId: newer!.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
      }
      // The newer run took #1 in as well, so it is that run's to answer.
      if (newerTookFirst) await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot}
        || ${JSON.stringify({ wakeCommentIds: [f.first, second], wakeCommentId: second })}::jsonb` })
        .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 120_000));
      const live = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")));
      return { second, live };
    }

    it("still answers #1, before #2, when #2 sent while the agent was paused drains first", async () => {
      const f = await seedRunningTurn({ chat: false });
      const { second, live } = await drainSecondFirst(f, f.userId);
      expect(live, "one live run").toHaveLength(1);
      const context = live[0]!.contextSnapshot as Record<string, unknown>;
      expect(queuedCommentIdsFromRunContext(context), "#1, then #2, each once").toEqual([f.first, second]);
      expect(context.wakeCommentId, "the latest is #2").toBe(second);
      expect(context.carriedQuestionCommentIds, "#1 is still named as owed").toEqual([f.first]);
      // Keyed: another sweep adds nothing.
      await deliverPendingPauseResumes(db, wakeup, new Date(Date.now() + 240_000));
      expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")))).toHaveLength(1);
    }, 60_000);

    it("still answers #1 after #2 when #2's run was already running at the sweep", async () => {
      const f = await seedRunningTurn({ chat: false });
      await drainSecondFirst(f, f.userId, false, true);
      // #2's run ends; the restart waiting behind it is admitted.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(
        eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "running")));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")));
      expect(run, "the restart's own run").toBeTruthy();
      const context = run!.contextSnapshot as Record<string, unknown>;
      expect(queuedCommentIdsFromRunContext(context), "#1 is still the restart's input").toEqual([f.first]);
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId,
        contextSnapshot: context, issueSummary: issue! });
      const told = renderPaperclipWakePrompt(payload, { resumedSession: true }).split("\n")
        .find(line => line.includes("are still unanswered"));
      expect(told, "the restarted run is told #1 is still unanswered").toContain(f.first);
    }, 60_000);

    it("sends no restart for #1 when the newer run that drained first already took it in", async () => {
      const f = await seedRunningTurn({ chat: false });
      const { second, live } = await drainSecondFirst(f, f.userId, true);
      expect(live.map(run => queuedCommentIdsFromRunContext(run.contextSnapshot ?? {})), "#1 and #2, once, in the newer run")
        .toEqual([[f.first, second]]);
      expect((await restartReceipts(f)).filter(r => r.status !== "skipped"), "no restart beside it").toEqual([]);
    }, 60_000);

    it("keeps another person's steer that a person's Stop readmitted, through the joining Pause's release", async () => {
      const f = await seedRunningTurn({ chat: false });
      const other = `user-${randomUUID()}`;
      await db.insert(authUsers).values({ id: other, name: "Another person", email: `${other}@example.test`,
        createdAt: f.t0, updatedAt: f.t0 });
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other,
        status: "active", membershipRole: "member" });
      const steer = await sendSecond(f);
      await db.update(issueComments).set({ authorUserId: other }).where(eq(issueComments.id, steer));
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "stop_then_pause", holdId, handedBack: [steer] });
      const wakes = await resumeTask(f, holdId);
      expect(wakes, "the person's Stop is not restarted").toEqual([]);
      const owners = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(steer)
          && ["queued", "deferred_issue_execution"].includes(wake.status));
      expect(owners.map(wake => wake.requestedByActorId), "exactly one live owner, the steer's author").toEqual([other]);
    }, 60_000);

    it("does not batch #1 into another person's newer run that drained first", async () => {
      const f = await seedRunningTurn({ chat: false });
      const other = `user-${randomUUID()}`;
      await db.insert(authUsers).values({ id: other, name: "Another person", email: `${other}@example.test`,
        createdAt: f.t0, updatedAt: f.t0 });
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other,
        status: "active", membershipRole: "member" });
      const { second, live } = await drainSecondFirst(f, other);
      expect(live.map(run => queuedCommentIdsFromRunContext(run.contextSnapshot ?? {})), "only #2, in its own run")
        .toEqual([[second]]);
    }, 60_000);

    it("restarts as the system for the person, without settling a message it does not name", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      const [sent] = await resumeTask(f, holdId);
      expect(sent).toMatchObject({ requestedByActorType: "system" });
      // The restarted run still acts for the person who owns the task.
      expect(sent!.run!.responsibleUserId).toBe(f.userId);
      // A message saved after the restart was sent is not one it names: its reply must not settle it.
      const later = randomUUID();
      await db.insert(issueComments).values({ id: later, companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: f.userId, body: "#3: one more thing.", clientRequestId: randomUUID() });
      await db.update(heartbeatRuns).set({ status: "succeeded", runtimeMode: "native", nativeIssueId: f.issueId,
        startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, sent!.run!.id));
      const [answer] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: sent!.run!.id, body: "ONE", createdAt: new Date(Date.now() + 1_000),
        updatedAt: new Date(Date.now() + 1_000) }).returning();
      await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { commentId: answer!.id } } })
        .where(eq(heartbeatRuns.id, sent!.run!.id));
      expect(await ownedIds(f, [f.first, later])).toEqual([later]);
    }, 60_000);

    it("carries nothing when the Pause joined a pending Stop that then fell back to cancelling the run", async () => {
      const f = await seedRunningTurn({ chat: true });
      // The person's Stop is pending on the live turn when the Pause lands.
      await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date(Date.now() - 2_000).toISOString(),
        userId: f.userId } } }).where(eq(heartbeatRuns.id, f.runId));
      const holdId = await pauseTask(f);
      // The Pause marks the turn and finds the Stop already ending it, so it only joins (pause-turn-before-cancel.ts).
      expect(await stopTaskPauseTurn(db, f.runId, f.userId, holdId)).toBe(true);
      // The interrupt is never confirmed, and the Stop's fallback cancels the run.
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
        resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ cancelledByActorType: "user", cancelledByUserId: f.userId,
          cancellation: { source: "operator", expected: true, initiator: { type: "user", id: f.userId },
            reason: "Stopped by a person", recordedAt: new Date().toISOString() } })}::jsonb` })
        .where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      const wakes = await resumeTask(f, holdId);
      expect(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))).not.toContain(f.first);
      expect(wakes.flatMap(wake => (wake.contextSnapshot.carriedQuestionCommentIds as string[] | undefined) ?? [])).toEqual([]);
    }, 60_000);

    /** The board's own hold routes, as the task page calls them. */
    function boardApp(f: Turn) {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: f.userId, companyIds: [f.companyId],
          source: "local_implicit", isInstanceAdmin: true };
        next();
      });
      app.use("/api", issueTreeControlRoutes(db));
      app.use(errorHandler);
      return app;
    }
    const resumedWakes = async (f: Turn) => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.reason, "issue_tree_resumed"))))
      .filter(wake => wake.status !== "skipped");

    it("carries a cancelled run's input on the board's own Pause and Resume, with Wake affected agents", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      const app = boardApp(f);
      // "More task actions", "Pause work": the board's leaf pause, which cancels the run (no turn has begun).
      const paused = await request(app).post(`/api/issues/${f.issueId}/tree-holds`)
        .send({ mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" } });
      expect(paused.status, JSON.stringify(paused.body)).toBeLessThan(300);
      const [cancelled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(cancelled!.status).toBe("cancelled");
      // The cancelled run's executor unwinds and settles its preparation (heartbeat.ts).
      await settleCancelledLegacyPreparation(db, { run: cancelled!, providerDispatchStarted: false });
      // "Resume work", with the dialog's default "Wake affected agents".
      const released = await request(app).post(`/api/issues/${f.issueId}/tree-holds/${paused.body.hold.id}/release`)
        .send({ metadata: { wakeAgents: true } });
      expect(released.status, JSON.stringify(released.body)).toBeLessThan(300);
      const wakes = await resumedWakes(f);
      expect(wakes, "one keyed restart, no plain wake beside it").toHaveLength(1);
      expect(wakes[0]!.idempotencyKey).toBe(`tree-hold-resume:${f.runId}`);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
    }, 60_000);

    /** The board's Pause of the task ("More task actions", "Pause work") and its Resume with "Wake affected agents". */
    async function boardPauseThenResume(f: Turn, holdId?: string) {
      const app = boardApp(f);
      if (!holdId) {
        const paused = await request(app).post(`/api/issues/${f.issueId}/tree-holds`)
          .send({ mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" } });
        expect(paused.status, JSON.stringify(paused.body)).toBeLessThan(300);
        holdId = paused.body.hold.id as string;
      }
      const released = await request(app).post(`/api/issues/${f.issueId}/tree-holds/${holdId}/release`)
        .send({ metadata: { wakeAgents: true } });
      expect(released.status, JSON.stringify(released.body)).toBeLessThan(300);
      return resumedWakes(f);
    }

    it.each([false, true])("wakes nothing a person's Stop ended before the board's Pause and Resume (chat %s)", async chat => {
      const f = await seedRunningTurn({ chat });
      await endStoppedTurn(f, { stop: "person_stop" });
      expect(await boardPauseThenResume(f), "the person stopped this work; Resume does not restart it").toEqual([]);
    }, 60_000);

    it("wakes nothing when the board's Pause only joined a person's Stop", async () => {
      const f = await seedRunningTurn({ chat: false });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "stop_then_pause", holdId });
      expect(await boardPauseThenResume(f, holdId)).toEqual([]);
    }, 60_000);

    it("still wakes a task whose last run ended on its own, with Wake affected agents", async () => {
      const f = await seedRunningTurn({ chat: false });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
      const wakes = await boardPauseThenResume(f);
      expect(wakes.map(wake => wake.idempotencyKey), "the plain wake of the board's default Resume").toEqual([null]);
    }, 60_000);

    it("restarts a paused task moved out of the paused tree before the board's Resume, with Wake affected agents", async () => {
      const f = await seedRunningTurn({ chat: false, beforeFirstTurn: true });
      const parentId = randomUUID();
      await db.insert(issues).values({ id: parentId, companyId: f.companyId, title: "TEST parent", status: "in_progress",
        responsibleUserId: f.userId });
      await db.update(issues).set({ parentId }).where(eq(issues.id, f.issueId));
      const app = boardApp(f);
      // The board pauses the parent's whole tree, which cancels the task's run.
      const paused = await request(app).post(`/api/issues/${parentId}/tree-holds`)
        .send({ mode: "pause", releasePolicy: { strategy: "manual", note: "subtree_pause" } });
      expect(paused.status, JSON.stringify(paused.body)).toBeLessThan(300);
      const [cancelled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(cancelled!.status).toBe("cancelled");
      await settleCancelledLegacyPreparation(db, { run: cancelled!, providerDispatchStarted: false });
      // The task is moved out of the paused tree, then the board resumes the tree with "Wake affected agents".
      await db.update(issues).set({ parentId: null }).where(eq(issues.id, f.issueId));
      const released = await request(app).post(`/api/issues/${parentId}/tree-holds/${paused.body.hold.id}/release`)
        .send({ metadata: { wakeAgents: true } });
      expect(released.status, JSON.stringify(released.body)).toBeLessThan(300);
      const wakes = await resumedWakes(f);
      expect(wakes.map(wake => wake.idempotencyKey), "the one keyed restart").toEqual([`tree-hold-resume:${f.runId}`]);
      expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload)).toEqual([f.first]);
    }, 60_000);
  });

  describe("unchanged: other stops still settle the message", () => {
    it("a person's Stop: its \"Stopped.\" still retires #1", async () => {
      const f = await seedRunningTurn({ chat: true });
      await endStoppedTurn(f, { stop: "person_stop" });
      expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
      expect(await ownedIds(f, [f.first])).toEqual([]);
    }, 60_000);

    it("a person's Stop that a task Pause then joined: its \"Stopped.\" still retires #1", async () => {
      const f = await seedRunningTurn({ chat: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "stop_then_pause", holdId });
      expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
      expect(await ownedIds(f, [f.first])).toEqual([]);
    }, 60_000);

    // Out of this change: an agent Pause's turn stop (agent-pause-resume.ts) keeps today's reading.
    it("an agent Pause's turn stop is unchanged", async () => {
      const f = await seedRunningTurn({ chat: true });
      await endStoppedTurn(f, { stop: "agent_pause" });
      expect(await ownedIds(f, [f.first])).toEqual([]);
    }, 60_000);

    it("a Pause after #0 was answered does not owe #0 again", async () => {
      const f = await seedRunningTurn({ chat: true, answeredBefore: true });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(await ownedIds(f, [f.earlier!])).toEqual([]);
    }, 60_000);

    it("the Resume restarts the stopped work once", async () => {
      const f = await seedRunningTurn({ chat: false });
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      expect(await resumeTask(f, holdId)).toHaveLength(1);
      expect(await resumePass(f, { actorType: "system", actorId: "system" })).toEqual([]);
      expect(await restarts(f)).toHaveLength(1);
      const [run] = await db.select({ resume: sql<Record<string, unknown>>`${heartbeatRuns.resultJson}->'treeHoldResume'` })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run?.resume).toMatchObject({ state: "delivered", holdId });
    }, 60_000);
  });
});
