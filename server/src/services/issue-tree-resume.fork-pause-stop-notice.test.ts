// test-budget:allow-standalone-db: fork-only caught RED (tracker #26899); the owning suites (issue-tree-control-service.test.ts, issue-tree-control-routes.test.ts) are upstream files that fork cases may not extend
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
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { resumePauseInterruptedWork } from "./issue-tree-resume.js";
import { conversationOwedInputs, unansweredHandedInputs } from "./conversation-owed-input.js";
import { nativeFinalReplyKey } from "./heartbeat-run-summary.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();

/** Who ended the turn: a task Pause; a person's Stop; a person's Stop that a task Pause then joined; an agent Pause. */
type Stop = "task_pause" | "person_stop" | "stop_then_pause" | "agent_pause";

describe.skipIf(!support.supported)("a task Pause's turn-stop note is not the answer to the stopped message", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-stop-notice-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task (or a chat) whose agent is running message #1 as a live Pi turn. With `answeredBefore`, an earlier
   * message #0 was already answered by an earlier run. */
  async function seedRunningTurn(input: { chat: boolean; answeredBefore?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), wakeId = randomUUID(), first = randomUUID(), turnId = randomUUID();
    // #1 is sent a little before now; the Pause and everything after it happen at the real clock, after the hold exists.
    const t0 = new Date(Date.now() - 60_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: t0, updatedAt: t0 });
    await db.insert(companies).values({ id: companyId, name: "Paused turn", issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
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
      runtimeMode: "native", runtimeModeResolvedAt: at(200), nativeIssueId: issueId, wakeupRequestId: wakeId, responsibleUserId: userId,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: first, wakeCommentIds: [first],
        ...(input.chat ? { conversationSessionGeneration: 0 } : {}) },
      createdAt: at(100), startedAt: at(200) });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: at(200) }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values(prpEvent({ companyId, agentId, runId, seq: 1, turnId, eventType: "turn.started",
      payload: { status: "inProgress" }, createdAt: at(15_000) }));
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
    const { hold } = await issueTreeControlService(db).createHold(f.companyId, f.issueId, {
      mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" },
      actor: { actorType: "user", actorId: f.userId, userId: f.userId },
    });
    return hold.id;
  }

  /**
   * The stopped turn's end, as the server stored it for a filmed task Pause: the marks the stop
   * wrote, Pi's interrupt acknowledgement, its final "Stopped." item, the run succeeded, and that item saved as
   * the run's reply. `stop` names who stopped the turn; `partial` is an answer the stop cut.
   */
  async function endStoppedTurn(f: Turn, input: { stop: Stop; holdId?: string; partial?: string }) {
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
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    return reply!;
  }

  /** The person's Resume: the production release and the restart pass the board route runs after it. */
  async function resumeTask(f: Turn, holdId: string) {
    const actor = { actorType: "user" as const, actorId: f.userId };
    await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, holdId, { actor: { ...actor, userId: f.userId } });
    const wakes: Array<{ reason: string; payload: Record<string, unknown>; contextSnapshot: Record<string, unknown> }> = [];
    const failures = await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.issueId], actor,
      suppressedByHoldId: holdId, rootIssueId: f.issueId,
      // The restart's one wake, recorded as the queue receives it; the queue itself is not under test here.
      wakeup: async (_agentId, opts) => { wakes.push(opts); return { id: randomUUID() }; } });
    expect(failures).toEqual([]);
    return wakes;
  }

  const ownedIds = async (f: Turn, ids: string[]) => unansweredHandedInputs(db, f.companyId, f.issueId, ids);

  describe("seam 1: the Resume restarts the stopped work with the message it was working on", () => {
    for (const chat of [false, true]) {
      it(`carries #1, the stopped turn's own message, on the restart's one wake (${chat ? "chat" : "ordinary task"})`, async () => {
        const f = await seedRunningTurn({ chat });
        // #2 is sent while #1 runs, as in the film; carrying #2 itself is the hold's own wake carry.
        await sendSecond(f);
        const holdId = await pauseTask(f);
        await endStoppedTurn(f, { stop: "task_pause", holdId });
        const wakes = await resumeTask(f, holdId);
        console.info("restart wakes", JSON.stringify(wakes.map(wake => ({ reason: wake.reason,
          carried: queuedCommentIdsFromWakePayload(wake.payload), context: wake.contextSnapshot.wakeCommentIds }))));
        expect(wakes.map(wake => wake.reason)).toEqual(["issue_tree_resumed"]);
        expect(queuedCommentIdsFromWakePayload(wakes[0]!.payload), "the stopped turn's own message goes with the restart")
          .toContain(f.first);
        expect(wakes[0]!.contextSnapshot.wakeCommentIds).toContain(f.first);
      }, 60_000);
    }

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
      console.info("owed after the Pause", JSON.stringify(owed.get(f.issueId) ?? null));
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
      const second = await sendSecond(f);
      const holdId = await pauseTask(f);
      await endStoppedTurn(f, { stop: "task_pause", holdId });
      // The restarted run, started by the person's Resume, answers both messages in one reply.
      const [resumeWake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
        source: "assignment", triggerDetail: "system", reason: "issue_tree_resumed", status: "completed",
        requestedByActorType: "user", requestedByActorId: f.userId, idempotencyKey: `tree-hold-resume:${f.runId}`,
        payload: { issueId: f.issueId }, createdAt: new Date(), updatedAt: new Date() }).returning();
      const resumedRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: resumedRunId, companyId: f.companyId, agentId: f.agentId, status: "succeeded",
        invocationSource: "assignment", runtimeMode: "native", nativeIssueId: f.issueId, wakeupRequestId: resumeWake!.id,
        contextSnapshot: { issueId: f.issueId, wakeReason: "issue_tree_resumed", interruptedRunId: f.runId, conversationSessionGeneration: 0 },
        createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() });
      const [answer] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: resumedRunId, body: "ONE\nTWO", createdAt: new Date(), updatedAt: new Date() })
        .returning();
      await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { commentId: answer!.id } } })
        .where(eq(heartbeatRuns.id, resumedRunId));
      expect(await ownedIds(f, [f.first, second])).toEqual([]);
      expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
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
      const again = await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.issueId],
        actor: { actorType: "user", actorId: f.userId }, wakeup: async () => { throw new Error("restarted twice"); } });
      expect(again).toEqual([]);
      const [run] = await db.select({ resume: sql<Record<string, unknown>>`${heartbeatRuns.resultJson}->'treeHoldResume'` })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run?.resume).toMatchObject({ state: "delivered", holdId });
    }, 60_000);
  });
});
