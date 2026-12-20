import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { runningProcesses } from "../adapters/index.js";
import express from "express";
import request from "supertest";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues, issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { createWakeQueue, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { prepareConversationTurn, settleConversationTurn } from "../services/agent-conversations.js";
import { buildPaperclipWakePayload, mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message steered into a running chat turn is ACKNOWLEDGED by the provider, and the message's own wake is cancelled at the ACK. If the run then ends with no reply that
// COVERS the message (a reply the run saved AFTER the ACK in the same turn), nothing owns the message any more: no reply, and no wake. The run's end must leave exactly ONE live
// delivery for it (the wake released once, in the kept conversation); a covered message must leave none.
// Real PostgreSQL; the wake queue's own release (the drain that promotes the next deferred wake) is what runs.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a steered message whose run ends without a reply that covers it", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("steered-wake-kept-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const chatRuns = (companyId: string, agentId: string, issueId: string) => and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
  );
  const resolveSessionBeforeForWakeup: WakeQueueDeps["resolveSessionBeforeForWakeup"] = async ({ companyId, agentId, taskKey }) => {
    const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    return agent && taskKey ? createHeartbeatRunState(db).resolveSessionBeforeForWakeup(agent, taskKey) : null;
  };

  /**
   * A chat run that opened on ALPHA, with KIWI steered into its turn: the ACK is recorded on the run and KIWI's wake is cancelled, as the ACK leaves them. `end` says how the run ended and
   * `reply` when (if at all) the run saved a reply relative to the ACK.
   */
  async function ended(input: { status: "succeeded" | "failed" | "cancelled" | "running"; reply?: "after_ack" | "before_ack" | "none"; waiting?: boolean;
    revisedBeforeStart?: boolean; duringTool?: boolean; secondFinal?: boolean; receipt?: boolean; batch?: boolean; noNote?: boolean; laterTurn?: boolean;
    attribution?: "omitted" | "empty" | "malformed" | "opening" | "progress" | "other_turn" | "early_final" | "wrong_source" | "no_entry" | "steer_only" }) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const t0 = new Date(Date.now() - 600_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Steered", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-30), updatedAt: at(-30) });
    if (input.revisedBeforeStart) await reviseOpening({ companyId, issueId: issue!.id, alphaId, userId }, at(-10));
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "KIWI", createdAt: at(30) });
    const ackAt = at(60);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.status, runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: t0, startedAt: t0, finishedAt: input.status === "running" ? null : at(120),
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: input.batch ? [alphaId, randomUUID()] : [alphaId], conversationSessionGeneration: issue!.conversationSessionGeneration },
      resultJson: {} });
    const chat = and(eq(issues.companyId, companyId), eq(issues.conversationAgentId, agentId), eq(issues.id, issue!.id));
    const sourceRun = and(chatRuns(companyId, agentId, issue!.id), eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(chat);
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: input.status === "running" ? "executing" : "committed" });
    if (input.duringTool) {
      const event = { companyId, runId, agentId };
      if (input.laterTurn) await db.insert(heartbeatRunEvents).values({ ...event, seq: 0, eventType: "turn.started",
        createdAt: t0, payload: { prpEvent: { turnId: "prior-turn" } } });
      const tool = { turnId: "turn-1", itemId: "call-1", payload: { kind: "builtinToolCall" } };
      await db.insert(heartbeatRunEvents).values([
        { ...event, seq: 1, eventType: "turn.started", createdAt: at(1), payload: { prpEvent: { turnId: "turn-1" } } },
        { ...event, seq: 2, eventType: "item.started", createdAt: at(2), payload: { prpEvent: {
          turnId: "turn-1", itemId: "turn-1:input:opening", payload: { kind: "userMessage" } } } },
        { ...event, seq: 3, eventType: "item.started", createdAt: at(5), payload: { prpEvent: tool } },
        { ...event, seq: 90, eventType: "item.completed", createdAt: at(55), payload: { prpEvent: tool } },
        { ...event, seq: 91, eventType: "item.completed", createdAt: ackAt, sourceEventId: `${runId}:ack`, payload: { prpEvent: {
          turnId: "turn-1", itemId: `turn-1:steer:${kiwiId}`, payload: { kind: "steering_acknowledgement" } } } },
      ]);
    }
    // KIWI's own wake, as the ACK leaves it.
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30), finishedAt: ackAt,
      idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
        wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId, wakeCommentIds: [kiwiId] } } }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [kiwiId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1",
      acknowledgedAt: ackAt.toISOString(), afterEventSeq: 91,
      ...(input.duringTool && !input.noNote ? { combinedOpeningId: alphaId } : {}) } } } }).where(sourceRun);
    if (input.reply && input.reply !== "none") {
      const [reply] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: runId,
        body: input.attribution === "progress" ? "Still working" : input.duringTool ? "ALPHA and KIWI" : "an answer", createdAt: input.reply === "after_ack" ? at(90) : at(45) }).returning();
      const shape = input.attribution;
      const answers = shape === "omitted" ? undefined : shape === "empty" ? [] : shape === "malformed" ? kiwiId
        : shape === "opening" ? [alphaId] : shape === "steer_only" ? [kiwiId] : [alphaId, kiwiId];
      const sourceEventId = `${runId}:final`;
      if (shape !== "no_entry") await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 92,
        eventType: "item.started", sourceEventId: `${runId}:input`, createdAt: at(61),
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${kiwiId}`, payload: { kind: "userMessage" } } } });
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: shape === "early_final" ? 90 : 93,
        eventType: "item.completed", sourceEventId, createdAt: at(62),
        payload: { prpEvent: { turnId: shape === "other_turn" ? "turn-2" : "turn-1", itemId: "turn-1:final",
          payload: { kind: "agentMessage", channel: "final", answers } } } });
      if (input.secondFinal) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 89,
        eventType: "item.completed", sourceEventId: `${runId}:earlier`, createdAt: at(54), payload: { prpEvent: {
          turnId: "turn-1", itemId: "turn-1:earlier", payload: { kind: "agentMessage", channel: "final", answers: [] } } } });
      const evidence = { ...(input.receipt ? { continuousReplies: { final: { commentId: reply!.id, questionCommentIds: [kiwiId] } } } : {}),
        presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id,
        sourceEventId: shape === "wrong_source" ? `${runId}:other` : sourceEventId },
        ...(shape === "progress" ? { semanticToolReceipts: { r: { operationId: "report_progress", result: { commentId: reply!.id } } } } : {}) };
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(evidence)}::jsonb` })
        .where(sourceRun);
    }
    // The run ended 'waiting' on a card it made: the chat is parked, as the product leaves it.
    if (input.waiting) await db.update(issues).set({ status: "in_review", conversationState: "waiting" }).where(chat);
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never).releaseIssueExecution;
    const end = () => release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    /** What owns this question now: its live wake or a run started for it. */
    const deliveries = async (id = kiwiId) => {
      const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${issue!.id}`,
          sql`(${agentWakeupRequests.payload}->>'commentId' = ${id} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${id})`));
      const live = wakes.filter(row => ["queued", "deferred_issue_execution", "claimed"].includes(row.status));
      const startedRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(chatRuns(companyId, agentId, issue!.id),
        sql`${heartbeatRuns.id} <> ${runId}`, sql`(${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${id} or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${id})`));
      return { live: live.length, runs: startedRuns.length, all: wakes.length, wakeId: wake!.id };
    };
    /** The chat's own settlement of the turn (what the run's end does for the conversation state). */
    const settle = async () => {
      const [row] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(sourceRun);
      await settleConversationTurn(db, row!);
      const [state] = await db.select({ status: issues.status, conversationState: issues.conversationState }).from(issues).where(chat);
      return state!;
    };
    return { end, release, deliveries, settle, alphaId, kiwiId, runId, companyId, issueId: issue!.id, agentId, userId, wakeId: wake!.id };
  }

  // The tray shows KIWI first. Stage the boundary controls while ALPHA is behind it, with the
  // revision and edit record the route saves together. Use the route once ALPHA is at the front.
  async function reviseOpening(f: { companyId: string; issueId: string; alphaId: string; userId: string }, at = new Date()) {
    await db.transaction(async tx => {
      await tx.update(issueComments).set({ body: "ALPHA revised", updatedAt: at }).where(and(
        eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.issueId),
        eq(issueComments.authorUserId, f.userId), eq(issueComments.id, f.alphaId),
      ));
      await tx.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: f.userId, createdAt: at,
        action: "issue.queued_comment_edited", entityType: "issue", entityId: f.issueId, details: { commentId: f.alphaId } });
    });
  }

  it.each(["opening", "steer only", "anonymous", "no reply", "failed", "refused", "stopped",
    "edit before original turn", "edit before answer", "edit before named answer", "edit before fresh answer",
    "edit during answer", "edit after answer", "unchanged save", "metadata only"])("a question before the steer: %s", async reply => {
    const revisedBeforeStart = reply === "edit before original turn";
    // If the person answers before the original turn ends, KIWI runs first and ALPHA becomes editable before the answer runs.
    const beforeAnswer = reply.startsWith("edit before") && !revisedBeforeStart;
    const fresh = reply === "edit before fresh answer";
    const f = await ended({ status: beforeAnswer ? "running" : "succeeded", duringTool: true, noNote: true, revisedBeforeStart });
    const { companyId, issueId, agentId, userId, runId, alphaId, kiwiId } = f;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "owner@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    // ALPHA opened the run. Its card was asked before KIWI entered the same turn.
    const inChat = chatRuns(companyId, agentId, issueId);
    const card = randomUUID();
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, sourceRunId: runId, createdByAgentId: agentId,
      sourceCommentId: alphaId, idempotencyKey: "season", kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "season", prompt: "Which season?", selectionMode: "single", options: [{ id: "spring", label: "Spring" }] }] } });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ semanticToolReceipts: {
      season: { operationId: "request_human_input", callId: "ask", result: { interaction: { id: card } } },
    } })}::jsonb` }).where(and(inChat, eq(heartbeatRuns.id, runId)));
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 4, eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: "ask", payload: { kind: "dynamicToolCall" } } } },
      { companyId, runId, agentId, seq: 92, eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${kiwiId}`, payload: { kind: "userMessage" } } } },
    ]);
    if (!beforeAnswer) await f.settle();
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), errorHandler);
    app.use("/api", issueRoutes(db, {} as never, {}), errorHandler);
    if (fresh) {
      await request(app).post(`/api/issues/${issueId}/interactions/${card}/respond`)
        .send({ answers: [{ questionId: "season", optionIds: ["spring"] }] }).expect(200);
    } else {
      // Keep the live owner registered through /approve. An untracked run takes the zombie path instead.
      const child = beforeAnswer ? spawn(process.execPath, ["-e", "process.stdin.resume()"]) : null;
      const closed = child && once(child, "close");
      if (child) runningProcesses.set(runId, { child, graceSec: 1, processGroupId: null });
      try {
        await request(app).post(`/api/issues/${issueId}/approve`).send({ interactionId: card, answer: "Spring" }).expect(200);
      } finally {
        if (child) {
          runningProcesses.delete(runId);
          child.stdin.end();
          await closed;
        }
      }
    }
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card);
    if (beforeAnswer) {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(inChat, eq(heartbeatRuns.id, runId)));
      await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(and(eq(nativeRunFinalizations.companyId, companyId),
        eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.runId, runId)));
      await f.settle();
    }
    await f.end();
    const queued = () => db.select().from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued")));
    const presented: string[] = [];
    const openingBodies: unknown[] = [];
    const edit = async () => {
      const path = `/api/issues/${issueId}/queued-comments`;
      const { body: queue } = await request(app).get(path).expect(200);
      expect(queue.entries[0]).toMatchObject({ comment: { id: alphaId, body: "ALPHA" }, canEdit: true });
      await request(app).patch(`${path}/${alphaId}`).send({ queueId: queue.queueId, revision: queue.revision,
        body: reply === "unchanged save" ? "ALPHA" : "ALPHA revised" }).expect(200);
    };
    let answers = 0;
    for (let turn = 0; turn < 3; turn++) {
      const next = await queued();
      if (!next.length) break;
      expect(next).toHaveLength(1);
      const run = next[0]!;
      const question = run.contextSnapshot?.interactionId === card;
      expect(question).toBe(turn === (beforeAnswer ? 1 : 0));
      if (beforeAnswer && question) {
        expect(presented).toEqual([kiwiId]);
        expect(run.startedAt).toBeNull();
        await edit();
      }
      const [started] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
        .where(and(inChat, eq(heartbeatRuns.id, run.id))).returning();
      await prepareConversationTurn(db, started!);
      const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId: run.id, contextSnapshot: { ...run.contextSnapshot, conversationMode: true } });
      if (!wake) throw new Error("missing promoted wake");
      presented.push(...wake.commentIds);
      openingBodies.push(...wake.comments.filter(c => c.id === alphaId).map(c => c.body));
      if (turn === 1 && (reply === "edit after answer" || reply === "unchanged save")) await edit();
      if (question) {
        answers++;
        if (reply === "edit during answer") await reviseOpening(f);
        if (reply === "metadata only") await db.update(issueComments).set({
          chatDeliveryIntent: { mode: "interrupt", state: "pending", runId: run.id, revision: randomUUID() }, updatedAt: new Date(),
        }).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
          eq(issueComments.authorUserId, userId), eq(issueComments.id, alphaId)));
        expect(wake.commentIds).toEqual(fresh ? [alphaId] : []);
        if (reply === "refused" || reply === "stopped") {
          const [notice] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
            createdByRunId: run.id, body: reply === "refused" ? "The model refused the request." : "Stopped." }).returning();
          await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { chosenSource: "semantic_result_summary", commentId: notice!.id } } })
            .where(and(inChat, eq(heartbeatRuns.id, run.id)));
        } else if (reply !== "no reply" && reply !== "failed") {
          const sourceEventId = `${run.id}:final`;
          const [saved] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
            createdByRunId: run.id, body: reply === "steer only" ? "KIWI only" : "ALPHA: Spring" }).returning();
          await db.insert(heartbeatRunEvents).values({ companyId, runId: run.id, agentId, seq: 300, eventType: "item.completed", sourceEventId,
            payload: { prpEvent: { turnId: "turn-2", itemId: "turn-2:final", payload: { kind: "agentMessage", channel: "final", text: saved!.body,
              answers: reply === "opening" || reply === "edit before named answer" ? [alphaId] : reply === "steer only" ? [kiwiId] : [] } } } });
          await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { chosenSource: "final_agent_message", commentId: saved!.id, sourceEventId } } })
            .where(and(inChat, eq(heartbeatRuns.id, run.id)));
        }
      }
      const status = !question ? "succeeded" : reply === "stopped" ? "cancelled" : ["failed", "refused"].includes(reply) ? "failed" : "succeeded";
      await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(and(inChat, eq(heartbeatRuns.id, run.id)));
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: run.id, phase: "committed" }).onConflictDoNothing();
      await f.release({ companyId, runId: run.id, now: new Date(), suppressImmediateRecovery: true });
    }
    expect(presented.filter(id => id === kiwiId)).toHaveLength(1);
    expect(answers).toBe(1);
    if (reply.startsWith("edit")) expect(openingBodies).toEqual(revisedBeforeStart ? [] : ["ALPHA revised"]);
    expect(presented.filter(id => id === alphaId)).toHaveLength(revisedBeforeStart || ["opening", "anonymous", "metadata only", "unchanged save"].includes(reply) ? 0 : 1);
    expect(await queued()).toHaveLength(0);
  }, 60_000);

  it.each(["both", "opening only", "before reset", "anonymous", "both before edit"])("a typed close survives when earlier question replies addressed %s", async paid => {
    const { companyId, issueId, agentId, userId, runId, alphaId, kiwiId, end, wakeId } = await ended({ status: "succeeded" });
    const generation = paid === "before reset" ? 2 : 1;
    const inChat = chatRuns(companyId, agentId, issueId);
    await db.update(issues).set({ conversationSessionGeneration: generation }).where(and(
      eq(issues.companyId, companyId), eq(issues.conversationAgentId, agentId), eq(issues.id, issueId),
    ));
    const question = { companyId, issueId, sourceRunId: runId, createdByAgentId: agentId, kind: "ask_user_questions" as const,
      payload: { version: 1 as const, questions: [{ id: "q", prompt: "Season?", selectionMode: "single" as const, options: [{ id: "s", label: "Spring" }] }] } };
    // A closed card can restore several messages that each had their own earlier answered question.
    for (const id of paid === "opening only" ? [alphaId] : [alphaId, kiwiId]) {
      const interactionId = randomUUID(), answerId = randomUUID(), sourceEventId = `${answerId}:final`;
      await db.insert(issueThreadInteractions).values({ ...question, id: interactionId, status: "answered", sourceCommentId: id,
        result: { version: 1, answers: [{ questionId: "q", optionIds: ["s"] }] }, resolvedByUserId: userId, resolvedAt: new Date() });
      await db.insert(heartbeatRuns).values({ id: answerId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(),
        contextSnapshot: { issueId, conversationSessionGeneration: 1, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered" } });
      const [saved] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: answerId, body: "Spring." }).returning();
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: answerId, seq: 300, eventType: "item.completed", sourceEventId,
        payload: { prpEvent: { turnId: "reply", itemId: "reply:final", payload: { kind: "agentMessage", channel: "final", text: saved!.body, answers: paid === "anonymous" ? [] : [id] } } } });
      await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { chosenSource: "final_agent_message", commentId: saved!.id, sourceEventId } } })
        .where(and(inChat, eq(heartbeatRuns.id, answerId)));
    }
    if (paid === "both before edit") await reviseOpening({ companyId, issueId, alphaId, userId });
    const close = randomUUID();
    await db.insert(issueThreadInteractions).values({ ...question, id: close, status: "cancelled", sourceCommentId: kiwiId, resolvedByUserId: userId,
      result: { version: 1, answers: [], cancelled: true }, resolvedAt: new Date() });
    const context = { issueId, interactionId: close, interactionKind: "ask_user_questions", interactionStatus: "cancelled", mutation: "interaction",
      sourceCommentId: kiwiId, conversationSessionGeneration: generation, wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId, wakeCommentIds: [alphaId, kiwiId] };
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", finishedAt: null,
      payload: { issueId, commentId: kiwiId, mutation: "interaction", interactionId: close, interactionKind: "ask_user_questions", interactionStatus: "cancelled",
        restoredFromCard: close, steeredWakeReleasedFromRun: runId, _paperclipWakeContext: context } }).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, eq(agentWakeupRequests.id, wakeId),
      ));
    await db.update(heartbeatRuns).set({ resultJson: { steeredWakeReleases: { [alphaId]: { wakeId }, [kiwiId]: { wakeId } } },
      contextSnapshot: { issueId, conversationSessionGeneration: generation } }).where(and(inChat, eq(heartbeatRuns.id, runId)));
    await end();
    const queued = await db.select().from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    const next = queued[0]!;
    expect(next.wakeupRequestId).toBe(wakeId);
    const promoted = next.contextSnapshot!;
    expect(promoted.interactionId).toBe(close);
    const responses = await materializeNativeInteractionResponses({ db, companyId, agentId, issueId, runId: next.id, interactionIds: [String(promoted.interactionId)] });
    expect(responses.map(r => [r.interactionId, r.response.status])).toEqual([[close, "cancelled"]]);
    const input = await buildPaperclipWakePayload({ db, companyId, agentId, runId: next.id, contextSnapshot: { ...promoted, conversationMode: true } });
    if (paid === "both before edit") {
      expect(input?.comments.map(c => [c.id, c.body])).toEqual([[alphaId, "ALPHA revised"]]);
    } else expect(input?.commentIds).toEqual(paid === "both" ? [] : paid === "opening only" ? [kiwiId] : [alphaId, kiwiId]);
  });

  // A promoted wake is consumed into the run started for it: count the run when there is one, else the live wake.
  const owners = (d: { live: number; runs: number }) => (d.runs > 0 ? d.runs : d.live);

  it.each(["succeeded", "failed", "cancelled"] as const)("a %s run with the message acknowledged and no reply leaves exactly one delivery for it", async status => {
    const f = await ended({ status, reply: "none" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a run that ends waiting on its own card, with the message acknowledged and no reply, still leaves exactly one delivery for it", async () => {
    const f = await ended({ status: "succeeded", reply: "none", waiting: true });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a reply the run saved BEFORE the acknowledgement does not cover the message (it was written without seeing it)", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it.each(["omitted", "empty", "malformed", "opening", "progress", "other_turn", "early_final", "wrong_source", "no_entry"] as const)(
    "a later comment without exact final attribution (%s) leaves KIWI pending with one wake", async attribution => {
      const f = await ended({ status: "succeeded", reply: "after_ack", attribution });
      const state = await f.settle();
      await f.end();
      await f.end();
      expect({ state, owners: owners(await f.deliveries()) }).toMatchObject({
        state: { status: "in_progress", conversationState: "active" }, owners: 1,
      });
    }, 60_000);

  it("a presented final that names KIWI after its entry covers it without a second delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
  }, 60_000);

  it("the run's end releases the message ONCE: ending it again adds no delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await f.end();
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("does not replay ALPHA when KIWI arrives during a tool and the one combined final lists the steer", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", attribution: "steer_only", duringTool: true });
    const state = await f.settle();
    const owed = await unansweredHandedInputs(db, f.companyId, f.issueId, [f.alphaId, f.kiwiId]);
    await f.end();
    await f.end();
    expect({ state, alpha: owners(await f.deliveries(f.alphaId)), kiwi: owners(await f.deliveries()), owed }).toEqual({
      state: { status: "in_review", conversationState: "waiting" }, alpha: 0, kiwi: 0, owed: [],
    });
  }, 60_000);

  it.each(["two finals", "exact receipt", "batch", "no combined instruction", "later turn", "failed", "cancelled"] as const)(
    "does not extend KIWI's credit to ALPHA for %s", async shape => {
    const f = await ended({ status: shape === "failed" || shape === "cancelled" ? shape : "succeeded",
      reply: "after_ack", attribution: "steer_only", duringTool: true, noNote: shape === "no combined instruction",
      laterTurn: shape === "later turn", secondFinal: shape === "two finals", receipt: shape === "exact receipt", batch: shape === "batch" });
    expect(await unansweredHandedInputs(db, f.companyId, f.issueId, [f.alphaId, f.kiwiId])).toEqual([f.alphaId]);
    await f.end();
    expect([owners(await f.deliveries(f.alphaId)), owners(await f.deliveries())]).toEqual([1, 0]);
  }, 60_000);

  it("a final naming only KIWI without an opening entry leaves the opening ALPHA actionable and does not redeliver KIWI", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", attribution: "steer_only" });
    const state = await f.settle();
    await f.end();
    await f.end();
    expect({ state, alpha: owners(await f.deliveries(f.alphaId)), kiwi: owners(await f.deliveries()) }).toEqual({
      state: { status: "in_progress", conversationState: "active" }, alpha: 1, kiwi: 0,
    });
  }, 60_000);

  it("a final naming ALPHA and KIWI settles the chat to waiting", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_review", conversationState: "waiting" });
    await f.end();
    expect(owners(await f.deliveries(f.alphaId))).toBe(0);
  }, 60_000);

  it("a question before the steer: a reply only to a later message leaves the opening owed with a wake", async () => {
    const f = await ended({ status: "succeeded", duringTool: true, noNote: true });
    const { companyId, issueId, agentId, userId, runId, alphaId, kiwiId } = f;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "owner@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    // The card asks about the second message, which the model read before asking. The opening stays unbound to the card.
    const card = randomUUID();
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, sourceRunId: runId, createdByAgentId: agentId,
      sourceCommentId: kiwiId, idempotencyKey: "season", kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "season", prompt: "Which season?", selectionMode: "single", options: [{ id: "spring", label: "Spring" }] }] } });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ semanticToolReceipts: {
      season: { operationId: "request_human_input", callId: "ask", result: { interaction: { id: card } } },
    } })}::jsonb` }).where(and(chatRuns(companyId, agentId, issueId), eq(heartbeatRuns.id, runId)));
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 92, eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${kiwiId}`, payload: { kind: "userMessage" } } } },
      { companyId, runId, agentId, seq: 93, eventType: "item.started", payload: { prpEvent: { turnId: "turn-1", itemId: "ask", payload: { kind: "dynamicToolCall" } } } },
    ]);
    await f.settle();
    await f.end();
    // The person answers the card long after the original turn ended. The answer's run carries the opening.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), errorHandler);
    app.use("/api", issueRoutes(db, {} as never, {}), errorHandler);
    await request(app).post(`/api/issues/${issueId}/approve`).send({ interactionId: card, answer: "Spring" }).expect(200);
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card);
    const inChat = chatRuns(companyId, agentId, issueId);
    const answerRun = (await db.select().from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued"))))[0];
    expect(answerRun?.contextSnapshot).toMatchObject({ interactionId: card, sourceCommentId: kiwiId, carriedQuestionCommentIds: [alphaId] });
    const [started] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
      .where(and(inChat, eq(heartbeatRuns.id, answerRun!.id))).returning();
    await prepareConversationTurn(db, started!);
    // During the answer's run the person sends a third and then a fourth message; the model reads both, then answers only the fourth.
    const t = Date.now(), when = (ms: number) => new Date(t + ms);
    const thirdId = randomUUID(), fourthId = randomUUID(), turnId = "answer-turn";
    await db.insert(issueComments).values([
      { id: thirdId, companyId, issueId, authorType: "user", authorUserId: userId, body: "THIRD: also the pond?", createdAt: when(1_000) },
      { id: fourthId, companyId, issueId, authorType: "user", authorUserId: userId, body: "FOURTH: and the shed?", createdAt: when(2_000) },
    ]);
    const [thirdWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: when(1_000), finishedAt: when(3_000),
      idempotencyKey: `conversation-comment:${thirdId}`,
      payload: { issueId, commentId: thirdId, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", commentId: thirdId, wakeCommentId: thirdId, wakeCommentIds: [thirdId] } } }).returning();
    const [fourthWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: when(2_000), finishedAt: when(4_000),
      idempotencyKey: `conversation-comment:${fourthId}`,
      payload: { issueId, commentId: fourthId, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", commentId: fourthId, wakeCommentId: fourthId, wakeCommentIds: [fourthId] } } }).returning();
    const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: answerRun!.id,
      body: "FOURTH: the shed can wait until May.", createdAt: when(5_000) }).returning();
    const sourceEventId = `${answerRun!.id}:final`;
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: answerRun!.id, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId } } },
      { companyId, runId: answerRun!.id, agentId, seq: 2, eventType: "item.started", payload: { prpEvent: { turnId, itemId: `${turnId}:input:${thirdId}`, payload: { kind: "userMessage" } } } },
      { companyId, runId: answerRun!.id, agentId, seq: 3, eventType: "item.started", payload: { prpEvent: { turnId, itemId: `${turnId}:input:${fourthId}`, payload: { kind: "userMessage" } } } },
      { companyId, runId: answerRun!.id, agentId, seq: 4, eventType: "item.completed", sourceEventId,
        payload: { prpEvent: { turnId, itemId: `${turnId}:final`, payload: { kind: "agentMessage", channel: "final", text: reply!.body, answers: [fourthId] } } } },
    ]);
    await db.update(heartbeatRuns).set({ resultJson: {
      queuedSteeringAcknowledgements: {
        [thirdId]: { status: "acknowledged", queueId: thirdWake!.id, turnId, acknowledgedAt: when(3_000).toISOString(), afterEventSeq: 2 },
        [fourthId]: { status: "acknowledged", queueId: fourthWake!.id, turnId, acknowledgedAt: when(4_000).toISOString(), afterEventSeq: 3 },
      },
      presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id, sourceEventId },
    } }).where(eq(heartbeatRuns.id, answerRun!.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: when(6_000) }).where(eq(heartbeatRuns.id, answerRun!.id));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: answerRun!.id, phase: "committed" }).onConflictDoNothing();
    await f.release({ companyId, runId: answerRun!.id, now: when(7_000), suppressImmediateRecovery: true });
    const openingOwed = (await unansweredHandedInputs(db, companyId, issueId, [alphaId])).includes(alphaId);
    expect(openingOwed, "the opening message M1 is still owed after the answer run ends").toBe(true);
    const openingDeliveries = await f.deliveries(alphaId);
    expect({ wakes: openingDeliveries.all, owners: owners(openingDeliveries) },
      "the opening message M1 gets exactly one successor wake carrying it").toEqual({ wakes: 1, owners: 1 });
    await f.release({ companyId, runId: answerRun!.id, now: when(8_000), suppressImmediateRecovery: true });
    const afterSecondEnd = await f.deliveries(alphaId);
    expect({ wakes: afterSecondEnd.all, owners: owners(afterSecondEnd) },
      "ending the answer run again adds no duplicate wake for the opening message").toEqual({ wakes: 1, owners: 1 });
  }, 60_000);

  it("two carried openings, both unanswered: answering the first leaves the second owed with a queued wake", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const t0 = new Date(Date.now() - 600_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Carried", issuePrefix: companyId.slice(0, 8) });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `owner-${companyId}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const inChat = chatRuns(companyId, agentId, issue!.id);
    const generation = issue!.conversationSessionGeneration;
    const m1Id = randomUUID(), m2Id = randomUUID(), kId = randomUUID();
    await db.insert(issueComments).values([
      { id: m1Id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "M1", createdAt: at(0), updatedAt: at(0) },
      { id: m2Id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "M2", createdAt: at(30), updatedAt: at(30) },
      { id: kId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "K", createdAt: at(40), updatedAt: at(40) },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: t0, startedAt: t0, finishedAt: at(120),
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: m1Id, wakeCommentIds: [m1Id], conversationSessionGeneration: generation },
      resultJson: {} });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "committed" });
    const wakePayload = (id: string) => ({ issueId: issue!.id, commentId: id, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
      wakeReason: "issue_commented", commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
    const [m2Wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30), finishedAt: at(65),
      idempotencyKey: `conversation-comment:${m2Id}`, payload: wakePayload(m2Id) }).returning();
    const [kWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(40), finishedAt: at(70),
      idempotencyKey: `conversation-comment:${kId}`, payload: wakePayload(kId) }).returning();
    const card = randomUUID();
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId: issue!.id, sourceRunId: runId, createdByAgentId: agentId,
      sourceCommentId: kId, idempotencyKey: "season", kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "season", prompt: "Which season?", selectionMode: "single", options: [{ id: "spring", label: "Spring" }] }] } });
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 1, eventType: "turn.started", createdAt: at(1), payload: { prpEvent: { turnId: "turn-1" } } },
      { companyId, runId, agentId, seq: 2, eventType: "item.started", createdAt: at(2), payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:input:opening", payload: { kind: "userMessage" } } } },
      { companyId, runId, agentId, seq: 40, eventType: "item.started", createdAt: at(45), payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${m2Id}`, payload: { kind: "userMessage" } } } },
      { companyId, runId, agentId, seq: 50, eventType: "item.started", createdAt: at(55), payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${kId}`, payload: { kind: "userMessage" } } } },
      { companyId, runId, agentId, seq: 60, eventType: "item.started", createdAt: at(58), payload: { prpEvent: { turnId: "turn-1", itemId: "ask", payload: { kind: "dynamicToolCall" } } } },
    ]);
    await db.update(heartbeatRuns).set({ resultJson: {
      queuedSteeringAcknowledgements: {
        [m2Id]: { status: "acknowledged", queueId: m2Wake!.id, turnId: "turn-1", acknowledgedAt: at(65).toISOString(), afterEventSeq: 60 },
        [kId]: { status: "acknowledged", queueId: kWake!.id, turnId: "turn-1", acknowledgedAt: at(70).toISOString(), afterEventSeq: 60 },
      },
      semanticToolReceipts: { season: { operationId: "request_human_input", callId: "ask", result: { interaction: { id: card } } } },
    } }).where(and(inChat, eq(heartbeatRuns.id, runId)));
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never).releaseIssueExecution;
    const settle = async (id: string) => {
      const [row] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      await settleConversationTurn(db, row!);
    };
    const deliveries = async (id = m2Id) => {
      const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${issue!.id}`,
          sql`(${agentWakeupRequests.payload}->>'commentId' = ${id} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${id})`));
      const live = wakes.filter(row => ["queued", "deferred_issue_execution", "claimed"].includes(row.status));
      const startedRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(inChat,
        sql`${heartbeatRuns.id} <> ${runId}`, sql`(${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${id} or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${id})`));
      return { live: live.length, runs: startedRuns.length, all: wakes.length, active: wakes.filter(row => row.status !== "cancelled").length };
    };
    await settle(runId);
    await release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    // The person answers the card; its answer run carries both openings that the turn held.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: true };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), errorHandler);
    app.use("/api", issueRoutes(db, {} as never, {}), errorHandler);
    await request(app).post(`/api/issues/${issue!.id}/approve`).send({ interactionId: card, answer: "Spring" }).expect(200);
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card);
    const answerRun = (await db.select().from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued"))))[0];
    expect(answerRun?.contextSnapshot).toMatchObject({ interactionId: card, sourceCommentId: kId, carriedQuestionCommentIds: [m1Id, m2Id] });
    const [startedAnswer] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issue!.id, startedAt: new Date() })
      .where(and(inChat, eq(heartbeatRuns.id, answerRun!.id))).returning();
    await prepareConversationTurn(db, startedAnswer!);
    // During the answer run the person sends a later message R; the model answers only R, never M1 or M2.
    const t = Date.now() + 1_000, when = (ms: number) => new Date(t + ms), turnId = "answer-turn";
    const rId = randomUUID();
    await db.insert(issueComments).values({ id: rId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "R", createdAt: when(1_000), updatedAt: when(1_000) });
    const [rWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: when(1_000), finishedAt: when(1_500),
      idempotencyKey: `conversation-comment:${rId}`, payload: wakePayload(rId) }).returning();
    const [reply] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: answerRun!.id,
      body: "R: answered.", createdAt: when(2_500) }).returning();
    const answerSourceEventId = `${answerRun!.id}:final`;
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: answerRun!.id, agentId, seq: 1, eventType: "turn.started", createdAt: when(100), payload: { prpEvent: { turnId } } },
      { companyId, runId: answerRun!.id, agentId, seq: 2, eventType: "item.started", createdAt: when(1_000), payload: { prpEvent: { turnId, itemId: `${turnId}:input:${rId}`, payload: { kind: "userMessage" } } } },
      { companyId, runId: answerRun!.id, agentId, seq: 4, eventType: "item.completed", sourceEventId: answerSourceEventId, createdAt: when(3_000),
        payload: { prpEvent: { turnId, itemId: `${turnId}:final`, payload: { kind: "agentMessage", channel: "final", text: reply!.body, answers: [rId] } } } },
    ]);
    await db.update(heartbeatRuns).set({ resultJson: {
      queuedSteeringAcknowledgements: {
        [rId]: { status: "acknowledged", queueId: rWake!.id, turnId, acknowledgedAt: when(1_500).toISOString(), afterEventSeq: 2 },
      },
      presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id, sourceEventId: answerSourceEventId },
    } }).where(eq(heartbeatRuns.id, answerRun!.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: when(4_000) }).where(eq(heartbeatRuns.id, answerRun!.id));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: issue!.id, runId: answerRun!.id, phase: "committed" }).onConflictDoNothing();
    await release({ companyId, runId: answerRun!.id, now: when(5_000), suppressImmediateRecovery: true });
    expect(await unansweredHandedInputs(db, companyId, issue!.id, [m1Id, m2Id])).toEqual([m1Id, m2Id]);
    // The first owed opening M1 wakes a run of its own.
    const m1Run = (await db.select().from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued"),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${m1Id}`)))[0];
    expect(m1Run, "the first carried opening M1 gets its successor run").toBeTruthy();
    const [startedM1] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issue!.id, startedAt: new Date() })
      .where(and(inChat, eq(heartbeatRuns.id, m1Run!.id))).returning();
    await prepareConversationTurn(db, startedM1!);
    // This run answers M1 only, and ends.
    const m1Turn = "m1-turn", m1SourceEventId = `${m1Run!.id}:final`;
    const [m1Reply] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: m1Run!.id,
      body: "M1: answered.", createdAt: new Date() }).returning();
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: m1Run!.id, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: m1Turn } } },
      { companyId, runId: m1Run!.id, agentId, seq: 3, eventType: "item.completed", sourceEventId: m1SourceEventId,
        payload: { prpEvent: { turnId: m1Turn, itemId: `${m1Turn}:final`, payload: { kind: "agentMessage", channel: "final", text: m1Reply!.body, answers: [m1Id] } } } },
    ]);
    await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { chosenSource: "final_agent_message", commentId: m1Reply!.id, sourceEventId: m1SourceEventId } },
      status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, m1Run!.id));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: issue!.id, runId: m1Run!.id, phase: "committed" }).onConflictDoNothing();
    await release({ companyId, runId: m1Run!.id, now: new Date(), suppressImmediateRecovery: true });
    const m2Owed = (await unansweredHandedInputs(db, companyId, issue!.id, [m2Id])).includes(m2Id);
    const m2Deliveries = await deliveries(m2Id);
    expect({ owed: m2Owed, wakes: m2Deliveries.active, owners: owners(m2Deliveries) },
      "the second carried opening M2 is still owed with exactly one queued wake").toEqual({ owed: true, wakes: 1, owners: 1 });
  }, 60_000);

  it("a reply saved before the acknowledgement leaves the steered message pending: the chat keeps working", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);
});
