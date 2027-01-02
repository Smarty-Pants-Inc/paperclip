import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, budgetIncidents, budgetPolicies, budgetResumeClaims, companyMemberships, heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeRunFinalizations, runIdentityContexts } from "@paperclipai/db";
import { longTaskConversation } from "../__tests__/helpers/long-task-conversation.js";
import { nativeRestartFixture } from "../__tests__/helpers/native-restart.js";
import { errorHandler } from "../middleware/index.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getStorageService } from "../storage/index.js";
import { deliverBudgetResumeContinuations } from "./budget-resume-continuation.js";
import { documentService } from "./documents.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { filterZombieCoalesceTarget } from "./heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "./heartbeat/queue.js";
import { mergeCoalescedContextSnapshot } from "./heartbeat/run-preparation.js";
import { issueService } from "./issues.js";
import { ASSIGNED_WORK_CONTINUATION_SOURCE } from "./recovery/assigned-work-sweep.js";
import { confirmationTurns, readQueuedInteractionResponse } from "./queued-interaction-response.js";
import { requestTaskRetry } from "./task-retry.js";

const leave = "Leave work that depends on those confirmations to their own turns.";
const check = "First read what the previous turn did.";
const reopened = "Reopened to carry out your yes";
const past = "Don't start their work again unless a newer message asks for it.";
const waits = "Say in your reply that it still waits for";
const lastWord = "it has the last word.";

// The fixture records actual provider openings from Runner. Seed the boundary left by
// the interrupted turn, not the decision, its wake, the successor, or its prompt.
describe("a confirmation has one executing turn", () => {
  const fixture = nativeRestartFixture();
  async function scenario(chat = false, history = 1, kept = false) {
    const t = await longTaskConversation(fixture, { history, bytes: 80, runs: history, actionsPerRun: 0 });
    const { db, companyId, issueId, agentId, person } = t;
    if (chat) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: person, conversationState: "active" }).where(eq(issues.id, issueId));
    // A conversation that goes on is given only what is new, so nothing from its history stands in for a yes it never got.
    // The fixture takes the finished task up again, so the server can add a turn of its own here.
    if (kept) { await t.wake((await t.say("Begin with February.")).id); await t.drain(); }
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", invocationSource: "automation", responsibleUserId: person,
      startedAt: new Date(), contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: busy!.id, phase: "observed",
      controllerBootId: randomUUID(), leaseOwner: randomUUID(), leaseExpiresAt: sql`now() + interval '5 minutes'` });
    await db.update(issues).set({ executionRunId: busy!.id, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    const path = `/api/issues/${issueId}`;
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      const runId = req.get("x-test-run");
      req.actor = runId ? { type: "agent", source: "agent_jwt", companyId, agentId, runId }
        : { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false,
            memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, getStorageService(), {}), errorHandler);
    const page = request(app);
    async function decide(kind: "request_confirmation" | "request_checkbox_confirmation" | "ask_user_questions" = "request_confirmation", accept = true, asked: Partial<typeof issueThreadInteractions.$inferInsert> = {}) {
      const box = kind === "request_checkbox_confirmation", question = kind === "ask_user_questions";
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind,
        createdByAgentId: agentId, sourceRunId: t.earlierRuns[0], continuationPolicy: "wake_assignee", title: "File the ledger?",
        payload: question ? { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", required: true,
          options: [{ id: "march", label: "March" }, { id: "may", label: "May" }] }] }
          : { version: 1, prompt: "File the ledger?", ...(box ? { options: [{ id: "march", label: "March" }] } : {}) }, ...asked }).returning();
      const saved = await page.post(`${path}/interactions/${card!.id}/${question ? "respond" : accept ? "accept" : "reject"}`)
        .send(question ? { answers: [{ questionId: "month", optionIds: ["march"] }] } : box ? { selectedOptionIds: ["march"] } : {});
      expect(saved.status, JSON.stringify(saved.body)).toBe(200);
      const wake = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'interactionId' = ${card!.id}`)))[0]!;
      const receipt = await wake();
      expect(receipt?.status).toBe("deferred_issue_execution");
      return { id: card!.id, wake, queued: () => readQueuedInteractionResponse(db, companyId, issueId, receipt.payload) };
    }
    // The route records the read asynchronously after HTTP finish. Await its commit before the unrelated reply.
    async function list(runId: string, id: string) {
      const channel = `listed_${runId.replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${channel}() returns trigger language plpgsql as $$begin
        perform pg_notify('${channel}', 'read'); return new; end$$;
        create trigger ${channel} after insert on heartbeat_run_events for each row when
        (new.event_type = 'interaction.response_read' and new.run_id = '${runId}' and new.payload->>'interactionId' = '${id}')
        execute function ${channel}()`));
      let resolve!: () => void;
      const event = new Promise<void>(ready => { resolve = ready; });
      const sub = await db.$client.listen(channel, resolve);
      try {
        const visible = await page.get(`${path}/interactions`).set("x-test-run", runId).expect(200);
        expect(visible.body).toContainEqual(expect.objectContaining({ id, status: "accepted" }));
        await event;
      } finally { await sub.unlisten(); }
    }
    async function settle(how: "lost" | "listed" | "stop-lost" | "stopped" | "closed", stoppedBy = person) {
      const stop = how === "stop-lost" || how === "stopped";
      const lost = how === "lost" || how === "stop-lost";
      await db.update(nativeRunFinalizations).set({ phase: lost ? "terminal_failure" : "committed", leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, busy!.id));
      if (!lost) await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
        createdByRunId: busy!.id, body: stop ? "Stopped." : "Checked May." });
      await db.update(heartbeatRuns).set({ status: lost ? "failed" : "succeeded", finishedAt: new Date(),
        ...(stop ? { resultJson: { personStop: { userId: stoppedBy, requestedAt: new Date().toISOString(), interrupt: { state: "acknowledged" } } } } : {}),
        ...(lost ? { errorCode: stop ? "native_workspace_sync_out_retry_exhausted" : "native_provider_terminal_failed" } : {})
      }).where(eq(heartbeatRuns.id, busy!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null,
        ...(how === "closed" ? { status: "done", completedAt: new Date() } : {}) }).where(eq(issues.id, issueId));
    }
    /** Her message goes into the turn that works: that turn has it, and no other one gets it. */
    const joins = async (body: string) => {
      const said = await t.say(body);
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ queuedSteeringAcknowledgements: { [said.id]: { status: "acknowledged" } } })}::jsonb` }).where(eq(heartbeatRuns.id, busy!.id));
      return said;
    };
    const notes = () => db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, reopened)));
    const lines = async () => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system")))).map(one => one.body);
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    const message = async () => t.wake((await t.say("And check June.")).id);
    /** The card's own turn begins and its sandbox doesn't come up. */
    async function fall() {
      t.hooks.beforeSelection = async () => { throw new Error("The sandbox didn't come up"); };
      await t.drain();
      t.hooks.beforeSelection = async () => {};
    }
    async function member() {
      const id = randomUUID();
      await db.insert(authUsers).values({ id, name: "Blair", email: `blair-${id.slice(0, 8)}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
      return id;
    }
    /** Another member of the company writes on the same task. */
    async function other(body: string, wakesAgent: string = agentId) {
      const id = await member();
      const [said] = await db.insert(issueComments).values({ companyId, issueId, body, authorType: "user", authorUserId: id }).returning();
      await t.heartbeat.wakeup(wakesAgent, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: id,
        payload: { issueId, commentId: said!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: said!.id, wakeCommentId: said!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return id;
    }
    /** What waits behind this turn starts through the turn's own queue, as on a server that has just ended it. */
    const release = async (runId: string) => {
      const unexpected = async () => { throw new Error("unexpected escalation"); };
      await createWakeQueue(db, { resolveResponsibleUserId: async (_company: unknown, _agent: unknown, context?: Record<string, unknown> | null) => typeof context?.responsibleUserId === "string" ? context.responsibleUserId : person, resolveSessionBeforeForWakeup: async () => null,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
        recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected } } as never)
        .releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    };
    /** The yes is older than the sweep's two minutes. */
    const age = (id: string) => db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '4 minutes'`, resolvedAt: sql`now() - interval '3 minutes'` }).where(eq(issueThreadInteractions.id, id));
    const sweep = async () => { await t.heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId }); await t.drain(); };
    return { ...t, fall, member, other, release, age, sweep, page, path, decide, list, settle, message, joins, notes, lines, status, live: busy!.id };
  }

  for (const chat of [false, true]) {
    const surface = chat ? "chat" : "task";
    it.each(["1a", "1b", "1c", "1d", "6a"])(`%s ${surface}: the history in front is not a second instruction`, async cell => {
      const t = await scenario(chat);
      const joined = cell === "1c" || cell === "1d";
      const write = async () => {
        const comment = await t.say("Check April too.");
        if (joined) await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentIds: [comment.id] })}::jsonb` }).where(eq(heartbeatRuns.id, t.live));
        return comment;
      };
      const earlier = cell === "1b" || cell === "1c" ? await write() : null;
      const card = await t.decide();
      const message = earlier ?? await write();
      await t.settle("lost");
      let first = true;
      t.hooks.beforeSelection = async run => {
        if (first && cell !== "6a") await t.list(run, card.id);
        first = false;
      };
      await t.wake(message.id);
      await t.drain();
      const turns = await t.turns();
      expect(turns[0]?.text).toContain("Check April too.");
      expect(turns.filter(turn => turn.text.includes(check))).toHaveLength(1);
      // What she wrote before her yes leaves the yes its own turn. What she wrote after it takes the yes along.
      expect(turns).toHaveLength(earlier ? 2 : 1);
      expect(turns[0]?.text.includes(leave)).toBe(Boolean(earlier));
      for (const part of [card.id, check]) expect(turns.at(-1)?.text).toContain(part);
      expect(turns.at(-1)?.text.includes(lastWord)).toBe(!earlier);
      expect(await card.queued()).toBeNull();
    }, 120_000);

    it.each(["4", "6b"])(`%s ${surface}: listing then replying does not acknowledge another turn's card`, async cell => {
      const t = await scenario(chat);
      const card = await t.decide();
      await t.list(t.live, card.id);
      if (cell === "6b") await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId,
        authorType: "agent", authorAgentId: t.agentId, createdByRunId: t.live, body: "The ledger was filed." });
      await t.settle("listed");
      const waiting = await card.queued();
      const atStart: boolean[] = [];
      t.hooks.beforeSelection = async () => { atStart.push(Boolean(await card.queued())); };
      await t.drain();
      expect(waiting?.source.interactionId).toBe(card.id);
      expect(atStart).toEqual([false]);
      const [own] = await t.turns();
      expect(own?.text).toContain(check);
      expect(own?.text).not.toContain(leave);
      expect((await t.runs()).at(-1)?.contextSnapshot?.interactionId).toBe(card.id);
      expect(await card.queued()).toBeNull();
      // The card has had its turn. No other one comes, so the next turn may go on with what that one left open.
      await t.continueTask();
      await t.drain();
      expect((await t.turns()).at(-1)?.text).not.toContain(leave);
      expect((await t.turns()).at(-1)?.text).not.toContain(check);
    }, 120_000);

    it.each(chat ? ["message"] : ["message", "reopen"])(`2b ${surface}: %s after Stop and a lost save carries the stranded yes once`, async mode => {
      const t = await scenario(chat);
      const card = await t.decide();
      await t.list(t.live, card.id);
      await t.settle("stop-lost");
      expect(await card.queued()).not.toBeNull();
      if (mode === "reopen") {
        const { issueId, companyId, agentId, person } = t;
        const { id: commentId } = await t.say("And check June.");
        // A person's comment reopens the blocked task before waking the agent.
        await t.db.update(issues).set({ status: "todo" }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
        await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_reopened_via_comment",
          requestedByActorType: "user", requestedByActorId: person,
          payload: { issueId, commentId, mutation: "comment", reopenedFrom: "blocked" },
          contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, reopenedFrom: "blocked",
            source: "issue.comment.reopen", wakeReason: "issue_reopened_via_comment" } });
      } else await t.message();
      await t.drain();
      await t.heartbeat.resumeDeferredExecutionReceipts();
      const turns = await t.turns();
      expect(turns[0]?.text).toContain("And check June.");
      expect(turns[0]?.text).toContain(check);
      expect(turns[0]?.text).toContain(card.id);
      expect(turns).toHaveLength(1);
      expect((await card.wake()).status).toBe("cancelled");
      expect(await card.queued()).toBeNull();
    }, 120_000);

    it.each(["turn", "start"])(`s2 ${surface}: the card's own %s falls, then she writes, and that turn brings the yes, once`, async how => {
      const t = await scenario(chat, 1, true);
      const card = await t.decide();
      await t.settle("listed");
      const fall = async (on: boolean) => {
        if (how === "turn") await t.failTurns(on);
        else t.hooks.beforeSelection = on ? async () => { throw new Error("The sandbox didn't come up"); } : async () => {};
      };
      await fall(true);
      await t.drain();
      expect((await card.wake()).status).toBe("failed");
      await fall(false);
      const before = (await t.turns()).length;
      await t.message();
      await t.drain();
      const after = (await t.turns()).slice(before);
      expect(after).toHaveLength(1);
      expect(after[0]?.text).toContain("And check June.");
      expect(after[0]?.text).toContain(check);
      expect(after[0]?.text).toContain(card.id);
      expect(after[0]?.text).not.toContain(leave);
      await t.message();
      await t.drain();
      expect((await t.turns()).at(-1)?.text).not.toContain(check);
      expect((await t.runs()).filter(run => run.contextSnapshot?.interactionId === card.id)).toHaveLength(1);
    }, 120_000);
  }

  it("s3: Done by mistake, back to Todo, and the turn of her next message brings the yes, once", async () => {
    const t = await scenario();
    const card = await t.decide();
    // The page's route saves both through this service. It also starts the queue in a heartbeat of its own, without the played provider.
    for (const status of ["done", "todo"]) await issueService(t.db).updateForCompany(t.issueId, t.companyId, { status, actorUserId: t.person });
    await t.settle("listed");
    await t.message();
    await t.drain();
    await t.message();
    await t.drain();
    const turns = await t.turns();
    expect(turns.map(turn => turn.text.includes(check))).toEqual([true, false]);
    expect(turns[0]?.text).toContain("And check June.");
    expect(turns[0]?.text).toContain(card.id);
    expect(turns[0]?.text).not.toContain(leave);
    expect((await card.wake()).status).toBe("cancelled");
  }, 120_000);

  it("s2: the turn of a second yes doesn't set off the first one, whose own start fell; her next message does", async () => {
    const t = await scenario();
    const a = await t.decide(), b = await t.decide("request_checkbox_confirmation");
    await t.settle("listed");
    await t.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date(), error: "The start fell" }).where(eq(agentWakeupRequests.id, (await a.wake()).id));
    await t.drain();
    const given = async () => (await t.turns()).map(turn => /(?:This turn owns these accepted confirmations|that work hasn't been carried out): ([^.]+)\./.exec(turn.text)?.[1] ?? null);
    expect(await given()).toEqual([b.id]);
    expect((await t.turns())[0]?.text).toContain(waits);
    await t.message();
    await t.drain();
    expect(await given()).toEqual([b.id, a.id]);
  }, 120_000);

  it.each(["Stop, then yes", "send now"])("%s: a yes after the Stop, or sent now, isn't held, and its own turn goes at once", async how => {
    {
      const t = await scenario(false, 1, true);
      const pressed = new Date(Date.now() - 1_000);
      const card = await t.decide();
      await t.settle("stopped");
      await t.db.update(heartbeatRuns).set(how === "send now"
        ? { status: "cancelled", errorCode: "operator_interrupted", resultJson: { cancelledByActorType: "user", cancelledByUserId: t.person, cancellation: { source: "queued_message", initiator: { type: "user", id: t.person }, recordedAt: new Date().toISOString() } } }
        : { resultJson: { personStop: { userId: t.person, requestedAt: pressed.toISOString(), interrupt: { state: "acknowledged" } } } }).where(eq(heartbeatRuns.id, t.live));
      await t.drain();
      expect((await t.turns()).filter(turn => turn.text.includes(check)), how).toHaveLength(1);
      expect((await card.wake()).status).toBe("completed");
    }
  }, 180_000);

  it.each(["its own turn", "the turn that brought it along"])("s1: she stops %s, and the yes comes back only with her word", async which => {
    const t = await scenario();
    const card = await t.decide();
    await t.settle("listed");
    await t.failTurns(true);
    await t.drain();
    if (which !== "its own turn") { await t.message(); await t.drain(); }
    await t.failTurns(false);
    const brought = (await t.runs()).filter(run => run.contextSnapshot?.interactionId === card.id || (run.contextSnapshot?.interactionIds as string[] | undefined)?.includes(card.id));
    await t.db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: t.person, requestedAt: new Date().toISOString(), interrupt: { state: "acknowledged" } } } })
      .where(eq(heartbeatRuns.id, (which === "its own turn" ? brought[0] : brought.at(-1))!.id));
    const before = (await t.turns()).length;
    await t.message();
    await t.drain();
    const after = (await t.turns()).slice(before);
    expect(after).toHaveLength(1);
    expect(after[0]?.text).not.toContain(check);
    expect(after[0]?.text).not.toContain(leave);
    // Nor does the server's sweep order it again.
    await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '4 minutes'`, resolvedAt: sql`now() - interval '3 minutes'` }).where(eq(issueThreadInteractions.id, card.id));
    await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
    await t.drain();
    expect((await t.turns()).slice(before).some(turn => turn.text.includes(check))).toBe(false);
  }, 120_000);

  it("a yes that an earlier version's turn has heard doesn't come back, not to the task's next agent either", async () => {
    const t = await scenario();
    const card = await t.decide();
    await t.settle("listed");
    await t.fall();
    const [next] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Successor", role: "engineer", adapterType: "paperclip_runner" }).returning();
    const told = () => confirmationTurns(t.db, { companyId: t.companyId, issueId: t.issueId, runId: randomUUID(), personId: t.person, mode: "standard", ownIds: [] });
    expect(await told()).toEqual({ own: [], bring: [], later: [], held: [card.id], past: [], after: [] });
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "succeeded", runtimeMode: "native", invocationSource: "automation",
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: t.issueId } });
    const past = { own: [], bring: [], later: [], held: [], past: [card.id], after: [] };
    expect(await told()).toEqual(past);
    await t.age(card.id);
    await t.sweep();
    expect((await t.turns()).some(turn => turn.text.includes(check))).toBe(false);
    await t.db.update(issues).set({ assigneeAgentId: next!.id }).where(eq(issues.id, t.issueId));
    expect(await told()).toEqual(past);
  }, 120_000);

  it("the yes's own turn gets the full framing after a turn that was told to leave it, and the turn after it needn't", async () => {
    const t = await scenario(false, 1, true);
    const earlier = await t.say("And check April.");
    const card = await t.decide();
    await t.settle("listed");
    await t.db.update(agentWakeupRequests).set({ requestedAt: sql`now() + interval '1 minute'` }).where(eq(agentWakeupRequests.id, (await card.wake()).id));
    const before = (await t.turns()).length;
    await t.wake(earlier.id);
    await t.drain();
    await t.message();
    await t.drain();
    const turns = (await t.turns()).slice(before);
    const own = turns.findIndex(turn => turn.text.includes(check));
    expect(turns[own]?.compact).toBe(false);
    expect(turns[own + 1]?.compact).toBe(true);
  }, 120_000);

  /** Four turns that nobody who gave the yes has caused. Afterwards nothing of it has started. */
  async function nobodyButHer(t: Awaited<ReturnType<typeof scenario>>, cardId: string) {
    const starts = (await t.runs()).filter(run => run.contextSnapshot?.interactionId === cardId).length;
    const [peer] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Peer", role: "engineer", adapterType: "paperclip_runner" }).returning();
    const written = async (author: Partial<typeof issueComments.$inferInsert>) => t.wake((await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "For your information.", ...author }).returning())[0]!.id);
    for (const opens of [() => written({ authorType: "agent", authorAgentId: peer!.id }), () => written({ authorType: "system" }), () => t.continueTask(), () => t.other("Check April.")]) {
      const before = (await t.turns()).length;
      await opens();
      await t.drain();
      expect((await t.turns()).length).toBeGreaterThan(before);
    }
    await t.sweep();
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toEqual([]);
    expect((await t.runs()).filter(run => run.contextSnapshot?.interactionId === cardId)).toHaveLength(starts);
  }

  it.each(["a card", "a Plan"])("%s whose start fell: another member's message, an agent's, the server's own and an automatic turn leave the yes alone; her message brings it, once", async kind => {
    const t = await scenario(false, 1, true);
    const card = kind === "a Plan" ? await approvedPlan(t) : await t.decide();
    await t.settle("listed");
    await t.fall();
    await nobodyButHer(t, card.id);
    await t.message();
    await t.drain();
    await t.message();
    await t.drain();
    const brought = (await t.turns()).filter(turn => turn.text.includes(check));
    expect(brought).toHaveLength(1);
    expect(brought[0]?.text).toContain("And check June.");
    expect(brought[0]?.text).toContain(lastWord);
    expect((await t.runs()).filter(run => run.status === "succeeded" && (run.contextSnapshot?.interactionIds as string[] | undefined)?.includes(card.id)).map(run => run.responsibleUserId)).toEqual([t.person]);
  }, 180_000);

  it.each(["in_progress", "in_review"])("a card asked in another member's turn that she accepts survives lost starts with nobody writing, and that member's message doesn't set it off (%s)", async status => {
    const t = await scenario(false, 1, true);
    const asker = randomUUID();
    await t.db.insert(authUsers).values({ id: asker, name: "Casey", email: `casey-${asker.slice(0, 8)}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: asker, principalType: "user", status: "active", membershipRole: "owner" });
    const [identity] = await t.db.insert(runIdentityContexts).values({ companyId: t.companyId, runId: t.earlierRuns[0]!, responsibleUserId: asker, cause: "instruction", correlationId: "dispatch", revision: 1, status: "accepted" }).returning();
    const card = await t.decide("request_confirmation", true, { sourceIdentityContextId: identity!.id });
    // The one who was asked writes while her yes waits: that turn leaves it alone.
    const [said] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "Check July.", authorType: "user", authorUserId: asker }).returning();
    await t.db.update(agentWakeupRequests).set({ requestedAt: sql`now() + interval '1 minute'` }).where(eq(agentWakeupRequests.id, (await card.wake()).id));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: asker,
      payload: { issueId: t.issueId, commentId: said!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, commentId: said!.id, wakeCommentId: said!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.settle("listed");
    t.hooks.beforeSelection = async run => { if ((await t.runs()).find(one => one.id === run)?.contextSnapshot?.interactionId === card.id) throw new Error("The sandbox didn't come up"); };
    await t.drain();
    t.hooks.beforeSelection = async () => {};
    expect((await t.turns()).find(turn => turn.text.includes("Check July."))?.text).not.toContain(check);
    await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
    await t.age(card.id);
    for (let n = 0; n < 3; n++) {
      // The server's own next try has its time.
      await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await t.heartbeat.promoteDueScheduledRetries();
      await t.sweep();
    }
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1);
    const brought = (await t.runs()).filter(run => run.status === "succeeded" && (run.contextSnapshot?.interactionId === card.id || (run.contextSnapshot?.interactionIds as string[] | undefined)?.includes(card.id)));
    expect(brought.map(run => run.responsibleUserId)).toEqual([asker]);
  }, 120_000);

  it("in Planning mode her next message brings the yes to a question that the planning asked", async () => {
    const t = await scenario();
    await t.decide();
    await t.settle("listed");
    await t.fall();
    await t.db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, t.issueId));
    await t.message();
    await t.drain();
    await t.message();
    await t.drain();
    const turns = (await t.turns()).map(turn => [turn.text.includes(check), turn.text.includes(waits)]);
    expect(turns[0]).toEqual([true, false]);
    expect(turns.slice(1).flat()).not.toContain(true);
  }, 120_000);

  /** A Plan in the task's own document, and the person's yes to it. */
  async function approvedPlan(t: Awaited<ReturnType<typeof scenario>>) {
    const { document } = await documentService(t.db).upsertIssueDocument({ issueId: t.issueId, key: "plan", format: "markdown", body: "File March first, then May." });
    await t.db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, t.issueId));
    const card = await t.decide("request_confirmation", true, { payload: { version: 1, prompt: "Shall I go by this plan?",
      target: { type: "issue_document", issueId: t.issueId, documentId: document.id, key: "plan", revisionId: document.latestRevisionId, revisionNumber: document.latestRevisionNumber } } });
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]?.workMode).toBe("standard");
    return { ...card, revision: document.latestRevisionId };
  }

  for (const chat of [false, true]) it.each([["waits", "a card"], ["fell", "a card"], ["waits", "a Plan"], ["fell", "a Plan"]])(`${chat ? "chat" : "task"}: her yes's own start %s (%s), and she writes "forget it": one turn has both, her word is the last, and nothing comes after it`, async (state, kind) => {
    const t = await scenario(chat, 1, true);
    const card = kind === "a Plan" ? await approvedPlan(t) : await t.decide();
    const words = "Forget it, I don't need it any more. Please close this.";
    if (state === "fell") { await t.settle("listed"); await t.fall(); }
    const before = (await t.turns()).length, runs = (await t.runs()).length;
    const said = await t.say(words);
    await t.wake(said.id);
    if (state === "waits") await t.settle("listed");
    await t.drain();
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
    await t.age(card.id);
    await t.sweep();
    const [hers, ...more] = (await t.turns()).slice(before);
    // The fixture takes a finished task up again, so the server can add a turn of its own. It has nothing of the yes.
    expect(more.filter(turn => turn.text.includes(check) || turn.text.includes(leave))).toEqual([]);
    for (const part of [words, check, card.id, lastWord]) expect(hers?.text).toContain(part);
    expect(hers?.text).not.toContain("This turn owns these accepted confirmations");
    expect(hers?.text).not.toContain(leave);
    expect((await t.runs()).slice(runs).filter(run => run.contextSnapshot?.interactionId === card.id)).toEqual([]);
    expect(await t.notes()).toHaveLength(0);
  }, 120_000);

  it("her later message went into the turn that worked, and that turn finishes the task: it isn't opened again, one line says so, and her next message brings the yes", async () => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.joins("Forget it. Please close this.");
    await t.settle("closed");
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.status()).toBe("done");
    expect(await t.notes()).toHaveLength(0);
    expect(await t.lines()).toEqual([expect.stringContaining("you have written something since")]);
    const before = (await t.turns()).length;
    await t.db.update(issues).set({ status: "todo", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(before).map(turn => turn.text.includes(check))).toEqual([true]);
    expect((await card.wake()).status).toBe("cancelled");
  }, 120_000);

  it("her later message went into the turn that worked, and the task stays open: the yes's own start doesn't come after it, one line says so, and her next message or her Retry brings the yes", async () => {
    for (const next of ["message", "Retry"]) {
      const t = await scenario(false, 1, true);
      const card = await t.decide();
      await t.joins("I'd rather have something else: only March, please.");
      await t.settle("listed");
      const before = (await t.turns()).length;
      await t.drain();
      await t.age(card.id);
      await t.sweep();
      expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toEqual([]);
      expect(await t.lines()).toEqual([expect.stringContaining("you have written something since")]);
      if (next === "message") await t.message();
      else await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "on_demand", triggerDetail: "manual", reason: "task_retry", requestedByActorType: "user", requestedByActorId: t.person,
        status: "completed", payload: { issueId: t.issueId } }).returning().then(async ([pressed]) => {
          const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "queued", invocationSource: "on_demand", responsibleUserId: t.person, wakeupRequestId: pressed!.id, contextSnapshot: { issueId: t.issueId } }).returning();
          expect(await confirmationTurns(t.db, { companyId: t.companyId, issueId: t.issueId, runId: run!.id, personId: t.person, mode: "standard", ownIds: [] })).toMatchObject({ bring: [card.id] });
        });
      if (next === "message") { await t.drain(); expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1); }
    }
  }, 180_000);

  it.each(["task", "chat"])("%s: her yes and a later message wait, and that message's turn gets no computer: both come once, without a new word from her", async surface => {
    const t = await scenario(surface === "chat", 1, true);
    const card = await t.decide();
    const before = (await t.turns()).length;
    await t.message();
    let falls = 1;
    t.hooks.beforeSelection = async () => { if (falls-- > 0) throw new Error("The sandbox didn't come up"); };
    await t.settle("listed");
    await t.drain();
    for (let n = 0; n < 3; n++) {
      await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await t.heartbeat.promoteDueScheduledRetries();
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.drain();
      await t.age(card.id);
      await t.sweep();
    }
    const turns = (await t.turns()).slice(before);
    expect(turns.filter(turn => turn.text.includes("And check June.") && turn.text.includes(check))).toHaveLength(1);
    expect(turns.filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it("the turn in front saves a new revision of the Plan and finishes the task: the older yes opens nothing, and one line says so", async () => {
    const t = await scenario(false, 1, true);
    const plan = await approvedPlan(t);
    await documentService(t.db).upsertIssueDocument({ issueId: t.issueId, key: "plan", format: "markdown", body: "File only March.", baseRevisionId: plan.revision, createdByAgentId: t.agentId });
    await t.settle("closed");
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect([await t.status(), await t.notes()]).toEqual(["done", []]);
    expect(await t.lines()).toEqual([expect.stringContaining("The new version needs a new yes.")]);
  }, 120_000);

  it("her yes's start fell, another member writes, that turn gets no computer either, and the task is in review: the server repeats that turn, without her yes, and her next message brings the yes", async () => {
    const status = "in_review";
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    await t.fall();
    const blair = await t.other("Check April.");
    await t.fall();
    await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
    await t.age(card.id);
    for (let n = 0; n < 2; n++) {
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await t.heartbeat.promoteDueScheduledRetries();
      await t.drain();
      await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
    }
    expect((await t.turns()).filter(turn => turn.text.includes("Check April."))).not.toHaveLength(0);
    expect((await t.runs()).filter(run => run.status === "succeeded" && run.responsibleUserId === blair)).not.toHaveLength(0);
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toEqual([]);
    await t.message();
    await t.drain();
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it.each(["the Plan has changed", "eight days have passed"])("a repeat that copied the yes from a failed repeat is due when %s: it has nothing of the yes", async since => {
    const t = await scenario(false, 1, true);
    const plan = await approvedPlan(t);
    await t.settle("listed");
    await t.fall();
    if (since === "the Plan has changed") await documentService(t.db).upsertIssueDocument({ issueId: t.issueId, key: "plan", format: "markdown", body: "File only March.", baseRevisionId: plan.revision, createdByUserId: t.person });
    else await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '9 days'`, resolvedAt: sql`now() - interval '8 days'` }).where(eq(issueThreadInteractions.id, plan.id));
    const before = (await t.turns()).length, retryOfRunId = (await t.runs()).at(-1)!.id;
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", requestedByActorType: "system", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery", retryOfRunId, interactionIds: [plan.id] } });
    await t.drain();
    const turns = (await t.turns()).slice(before);
    expect(turns.length).toBeGreaterThan(0);
    expect(turns.filter(turn => turn.text.includes(check))).toEqual([]);
    expect((await t.lines()).filter(line => line.startsWith("Your yes"))).toHaveLength(since === "the Plan has changed" ? 1 : 0);
  }, 120_000);

  for (const path of ["the Retry's own start", "the stopped turn's queue"]) it.each([["she", "a newer Plan"], ["she", "the same Plan"], ["another member", "the same Plan"]])(`${path}: the yes's own turn is stopped, and %s presses Retry with %s: only her own Retry brings the yes, and only for the Plan she saw`, async (who, which) => {
    const t = await scenario(false, 1, true);
    const plan = await approvedPlan(t);
    await t.settle("listed");
    await t.drain();
    const stopped = (await t.runs()).find(run => run.contextSnapshot?.interactionId === plan.id)!;
    await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ personStop: { userId: t.person, requestedAt: new Date().toISOString(), interrupt: { state: "acknowledged" } } })}::jsonb` }).where(eq(heartbeatRuns.id, stopped.id));
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
    if (which === "a newer Plan") await documentService(t.db).upsertIssueDocument({ issueId: t.issueId, key: "plan", format: "markdown", body: "File only March.", baseRevisionId: plan.revision, createdByUserId: t.person });
    const before = (await t.turns()).length, actorId = who === "she" ? t.person : await t.member();
    await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId, actorSource: "session", observedRunId: stopped.id, idempotencyKey: randomUUID() });
    if (path === "the Retry's own start") await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    else await t.release(stopped.id);
    await t.drain();
    const turns = (await t.turns()).slice(before), brings = who === "she" && which === "the same Plan";
    expect(turns).toHaveLength(1);
    expect(turns.filter(turn => turn.text.includes(check))).toHaveLength(brings ? 1 : 0);
    expect((await t.runs()).at(-1)?.contextSnapshot?.interactionId).toBe(brings ? plan.id : undefined);
    expect((await t.lines()).filter(line => line.startsWith("Your yes"))).toEqual(which === "a newer Plan" ? ["Your yes was to an older version of the Plan. The new version needs a new yes."]
      : brings ? [] : ["Your yes didn't go along with another person's Retry. Write here what should still be done."]);
    expect(turns[0]?.text.includes(`no longer count: ${plan.id}`)).toBe(!brings);
  }, 120_000);

  it.each([["a raised budget", "nobody"], ["a raised budget", "another member"], ["a restart", "nobody"], ["a restart", "another member"],
    ["a raised budget", "she, into that turn,"], ["a restart", "she, into that turn,"]])("the server goes on by itself after %s, and %s has written since: her yes goes along unless that turn hadn't heard it", async (after, writer) => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    // The start ended before its turn began: the budget was used up at admission, or the server went down.
    // Another member raises the budget. After a restart the server asks in the name of the turn's own person.
    const own = await card.wake(), status = after === "a raised budget" ? "cancelled" : "failed", raiser = await t.member();
    const [stopped] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status, errorCode: status === "cancelled" ? "cancelled" : "process_lost", invocationSource: "automation",
      responsibleUserId: t.person, wakeupRequestId: own.id, contextSnapshot: own.payload?._paperclipWakeContext as Record<string, unknown>, finishedAt: new Date() }).returning();
    await t.db.update(agentWakeupRequests).set({ status, runId: stopped!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, own.id));
    const brings = writer !== "another member";
    if (writer.startsWith("she")) {
      const said = await t.say("And check June.");
      await t.db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [said.id]: { status: "acknowledged" } } } }).where(eq(heartbeatRuns.id, stopped!.id));
    }
    if (writer === "another member") await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "Leave the ledger alone.", authorType: "user", authorUserId: raiser });
    const before = (await t.turns()).length;
    if (after === "a raised budget") {
      const scope = { companyId: t.companyId, scopeType: "agent", scopeId: randomUUID() };
      const [policy] = await t.db.insert(budgetPolicies).values({ ...scope, metric: "billed_cents", windowKind: "calendar_month_utc", amount: 500, isActive: false }).returning();
      const [incident] = await t.db.insert(budgetIncidents).values({ ...scope, policyId: policy!.id, metric: "billed_cents", windowKind: "calendar_month_utc", windowStart: new Date(Date.now() - 86_400_000),
        windowEnd: new Date(Date.now() + 86_400_000), thresholdType: "hard", amountLimit: 100, amountObserved: 100, status: "resolved" }).returning();
      await t.db.insert(budgetResumeClaims).values({ runId: stopped!.id, companyId: t.companyId, incidentId: incident!.id, actorUserId: raiser, actorSource: "session" });
      await deliverBudgetResumeContinuations(t.db);
    } else await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.person, actorSource: "session", observedRunId: stopped!.id, idempotencyKey: `restart:${stopped!.id}`, initiatedBy: "restart_recovery" });
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
    const turns = (await t.turns()).slice(before);
    expect(turns).toHaveLength(1);
    expect(turns.filter(turn => turn.text.includes(check))).toHaveLength(brings ? 1 : 0);
    expect((await t.lines()).filter(line => line.startsWith("Your yes"))).toEqual(brings || after === "a restart" ? [] : ["Your yes waits: someone has written or pressed Stop since. Write here if it should still be done."]);
    if (writer.startsWith("she")) expect(turns[0]?.text).toContain("They have the last word.");
    if (brings) return;
    expect(turns[0]?.text).toContain(waits);
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it.each(["her own Stop before its turn begins", "a used-up budget before its turn begins", "a used-up budget in the middle of its turn"])("the yes's start is cancelled by %s, and another member writes: his turn holds the yes, and her next message brings it, once", async by => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    const own = await card.wake();
    const [stopped] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "cancelled", errorCode: "cancelled", invocationSource: "automation", responsibleUserId: t.person,
      wakeupRequestId: own.id, contextSnapshot: own.payload?._paperclipWakeContext as Record<string, unknown>, ...(by.endsWith("in the middle of its turn") ? { startedAt: new Date() } : {}), finishedAt: new Date(),
      resultJson: by.startsWith("her own Stop") ? { cancelledByActorType: "user", cancelledByUserId: t.person } : { cancellation: { reason: "Budget used up", source: "control_plane", initiator: { type: "system" } } } }).returning();
    await t.db.update(agentWakeupRequests).set({ status: "cancelled", runId: stopped!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, own.id));
    const before = (await t.turns()).length;
    await t.other("Check April.");
    await t.drain();
    const his = (await t.turns()).slice(before);
    expect(his).toHaveLength(1);
    expect(his[0]?.text).not.toContain(check);
    expect((await t.runs()).at(-1)?.contextSnapshot?.confirmationTurns).toMatchObject({ held: [card.id], past: [] });
    await t.message();
    await t.drain();
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  for (const path of ["the Retry's own start", "the stopped turn's queue"]) it.each(["nobody writes", "she writes"])(`${path}: she stops the yes's turn and presses Retry, that turn gets no computer, and %s: the yes comes once all the same`, async then => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    await t.drain();
    const stopped = (await t.runs()).find(run => run.contextSnapshot?.interactionId === card.id)!;
    await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ personStop: { userId: t.person, requestedAt: new Date().toISOString(), interrupt: { state: "acknowledged" } } })}::jsonb` }).where(eq(heartbeatRuns.id, stopped.id));
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
    const before = (await t.turns()).length;
    await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.person, actorSource: "session", observedRunId: stopped.id, idempotencyKey: randomUUID() });
    t.hooks.beforeSelection = async () => { throw new Error("The sandbox didn't come up"); };
    if (path === "the Retry's own start") await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    else await t.release(stopped.id);
    await t.drain();
    t.hooks.beforeSelection = async () => {};
    expect((await t.turns()).slice(before)).toEqual([]);
    if (then === "she writes") await t.message();
    else await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_recovery_action_restored", requestedByActorType: "system", requestedByActorId: "execution-recovery", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_recovery_action_restored", source: "execution.reconciled", previousRunId: (await t.runs()).at(-1)!.id, retryOfRunId: (await t.runs()).at(-1)!.id } });
    await t.drain();
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it.each(["ends well", "falls"])("she sends her yes into the running turn with Steer, and that turn %s: the yes has had its turn only if it ended well", async how => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [card.id]: { status: "acknowledged", acknowledgedAt: new Date().toISOString() } } } }).where(eq(heartbeatRuns.id, t.live));
    await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, (await card.wake()).id));
    await t.settle(how === "falls" ? "lost" : "listed");
    const before = (await t.turns()).length;
    await t.other("Check April.");
    await t.drain();
    expect((await t.runs()).at(-1)?.contextSnapshot?.confirmationTurns).toMatchObject(how === "falls" ? { held: [card.id], past: [] } : { held: [], past: [card.id] });
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toHaveLength(how === "falls" ? 1 : 0);
  }, 120_000);

  it.each([1, 2])("her yes and her message wait behind another member's long answered one, and %s starts get no computer: hers come once, in her name, and nothing old comes back", async count => {
    const t = await scenario(false, 1, true);
    await t.other("Check April.");
    await t.settle("listed");
    await t.drain();
    const before = (await t.runs()).length;
    const [busy] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId, runtimeMode: "native", status: "running", invocationSource: "automation",
      responsibleUserId: t.person, startedAt: new Date(), contextSnapshot: { issueId: t.issueId, taskId: t.issueId } }).returning();
    await t.db.insert(nativeRunFinalizations).values({ companyId: t.companyId, issueId: t.issueId, runId: busy!.id, phase: "observed", controllerBootId: randomUUID(), leaseOwner: randomUUID(), leaseExpiresAt: sql`now() + interval '5 minutes'` });
    await t.db.update(issues).set({ executionRunId: busy!.id, executionLockedAt: new Date() }).where(eq(issues.id, t.issueId));
    await t.decide();
    await t.message();
    let falls: number = count;
    t.hooks.beforeSelection = async () => { if (falls-- > 0) throw new Error("The sandbox didn't come up"); };
    await t.db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, busy!.id));
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    await t.db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, t.issueId));
    await t.drain();
    const brought = (await t.turns()).filter(turn => turn.text.includes(check));
    expect(brought).toHaveLength(1);
    expect(brought[0]?.text).toContain("And check June.");
    expect((await t.runs()).slice(before).every(run => run.responsibleUserId === t.person)).toBe(true);
  }, 120_000);

  it.each(["its start waits", "its start fell", "its start fell and she writes", "its next try is due"])("a newer revision of the Plan needs a new yes: %s, and the older one starts nothing", async when => {
    const t = await scenario(false, 1, true);
    const plan = await approvedPlan(t);
    if (when !== "its start waits") await t.settle("listed");
    if (when === "its next try is due") {
      // The provider was full: the same start comes again later.
      t.hooks.beforeSelection = async () => { throw new Error("The sandbox didn't come up"); };
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      t.hooks.beforeSelection = async () => {};
    } else if (when !== "its start waits") await t.fall();
    const before = (await t.turns()).length, runs = (await t.runs()).length;
    await documentService(t.db).upsertIssueDocument({ issueId: t.issueId, key: "plan", format: "markdown", body: "File only March.", baseRevisionId: plan.revision, createdByAgentId: t.agentId });
    if (when === "its start waits") await t.settle("listed");
    if (when.includes("she writes")) await t.message();
    await t.drain();
    await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
    await t.heartbeat.promoteDueScheduledRetries();
    await t.drain();
    await t.age(plan.id);
    await t.sweep();
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toEqual([]);
    if (when === "its start waits") expect(await t.lines()).toEqual([expect.stringContaining("The new version needs a new yes.")]);
    expect((await t.runs()).slice(runs).filter(run => run.contextSnapshot?.interactionId === plan.id && run.status !== "cancelled")).toEqual([]);
  }, 120_000);

  it.each(["she", "another member"])("%s presses Stop on the turn in front while her yes waits: her own Stop holds it until her next message, and one line says so; another member's doesn't", async who => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    const before = (await t.turns()).length;
    await t.settle("stopped", who === "she" ? t.person : randomUUID());
    await t.drain();
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.age(card.id);
    await t.sweep();
    if (who === "she") {
      expect(await t.turns()).toHaveLength(before);
      expect(await t.lines()).toEqual([expect.stringContaining("you pressed Stop after it")]);
      await t.message();
      await t.drain();
    } else expect(await t.lines()).toEqual([]);
    expect((await t.turns()).slice(before).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it.each(["a card", "a Plan"])("the computer doesn't come up for %s's own turn and nobody writes: the sweep of assigned work starts it again, and that turn carries the yes out, once", async kind => {
    const t = await scenario(false, 1, true);
    const card = kind === "a Plan" ? await approvedPlan(t) : await t.decide();
    await t.settle("listed");
    await t.fall();
    // As assigned-work-sweep.ts sends it after one failure: it names the failed turn as the previous one, not as a retried one.
    const sweepStarts = async () => t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", requestedByActorType: "system",
      payload: { issueId: t.issueId, mutation: "assigned_work_invariant" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: ASSIGNED_WORK_CONTINUATION_SOURCE,
        assignedWorkViolation: "no_pending_path", previousRunId: (await t.runs()).at(-1)!.id } });
    await sweepStarts();
    await t.drain();
    expect((await t.runs()).find(run => run.contextSnapshot?.source === ASSIGNED_WORK_CONTINUATION_SOURCE)).toMatchObject({ status: "succeeded", responsibleUserId: t.person, contextSnapshot: { confirmationTurns: { bring: [card.id] } } });
    await sweepStarts();
    await t.drain();
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it.each(["nobody has said anything", "another member wrote", "a person pressed Stop"])("the server repeats the start that fell only while nobody has spoken: %s", async since => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    t.hooks.beforeSelection = async () => { throw new Error("The sandbox didn't come up"); };
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    t.hooks.beforeSelection = async () => {};
    expect((await t.runs()).some(run => run.contextSnapshot?.interactionId === card.id && run.status === "failed")).toBe(true);
    if (since === "another member wrote") await t.other("Please leave the ledger alone.");
    if (since === "a person pressed Stop") await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId, status: "cancelled", runtimeMode: "native", invocationSource: "automation",
      responsibleUserId: t.person, startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: t.issueId, taskId: t.issueId }, resultJson: { cancelledByActorType: "user", cancelledByUserId: t.person } });
    for (let n = 0; n < 3; n++) {
      await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await t.heartbeat.promoteDueScheduledRetries();
      await t.age(card.id);
      await t.sweep();
    }
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(since === "nobody has said anything" ? 1 : 0);
  }, 120_000);

  it("her message that joined a turn for another member doesn't carry her yes in that member's name: the yes waits for a turn of hers", async () => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.settle("listed");
    await t.fall();
    const blair = await t.other("Check April.");
    await t.drain();
    const said = await t.say("And check June.");
    const told = (personId: string) => confirmationTurns(t.db, { companyId: t.companyId, issueId: t.issueId, runId: randomUUID(), personId, mode: "standard", commentIds: [said.id], ownIds: [] });
    expect(await told(blair)).toMatchObject({ bring: [], held: [card.id] });
    expect(await told(t.person)).toMatchObject({ bring: [card.id], held: [], after: expect.arrayContaining([said.id]) });
  }, 120_000);

  it("a yes from more than a week ago whose own start still waits: her message doesn't take it along, and once that turn has finished the task, one line says that it wasn't done", async () => {
    const t = await scenario(false, 1, true);
    const card = await t.decide();
    await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '9 days'`, resolvedAt: sql`now() - interval '8 days'` }).where(eq(issueThreadInteractions.id, card.id));
    await t.message();
    await t.settle("listed");
    await t.drain();
    const brought = (await t.runs()).filter(run => run.status === "succeeded" && ((run.contextSnapshot?.confirmationTurns as { bring?: string[] } | undefined)?.bring ?? []).includes(card.id));
    expect(brought).toEqual([]);
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toEqual([]);
    expect(await t.lines()).toEqual([expect.stringContaining("you have written something since")]);
  }, 120_000);

  it.each(["a card", "a Plan"])("%s from more than a week ago: no turn takes the yes along, not with her own message either", async kind => {
    const t = await scenario(false, 1, true);
    const card = kind === "a Plan" ? await approvedPlan(t) : await t.decide();
    await t.settle("listed");
    await t.fall();
    await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '9 days'`, resolvedAt: sql`now() - interval '8 days'` }).where(eq(issueThreadInteractions.id, card.id));
    await nobodyButHer(t, card.id);
    await t.message();
    await t.drain();
    expect((await t.turns()).at(-1)?.text).toContain("And check June.");
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toEqual([]);
  }, 180_000);

  it("a yes that has been carried out is history for the agent who takes the task over", async () => {
    const t = await scenario();
    const card = await t.decide();
    await t.settle("listed");
    await t.drain();
    const [mine] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    const [next] = await t.db.insert(agents).values({ ...mine!, id: randomUUID(), name: "Successor" }).returning();
    await t.db.update(issues).set({ assigneeAgentId: next!.id }).where(eq(issues.id, t.issueId));
    await t.other("Take over and check June.", next!.id);
    await t.drain();
    const turn = (await t.turns()).at(-1)!;
    expect(turn.text).toContain("Take over and check June.");
    expect(turn.text).not.toContain(check);
    expect(turn.text).toContain(past);
    const plain = turn.text.replaceAll("\\", ""), given = plain.slice(plain.indexOf('"humanResponses":['), plain.indexOf('"unresolvedInteractionIds"'));
    expect(given).not.toContain(card.id);
  }, 120_000);

  it("4: a turn that only lists the card and finishes the task with its own work leaves the yes its turn", async () => {
    const t = await scenario();
    // Her yes came while that turn was already with the model.
    await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, agentId: t.agentId, runId: t.live, eventType: "turn.submitted", stream: "system", level: "info", payload: {} });
    const card = await t.decide();
    await t.list(t.live, card.id);
    await t.settle("closed");
    await t.drain();
    expect((await t.turns()).map(turn => turn.text.includes(check))).toEqual([true]);
    expect((await t.runs()).at(-1)?.contextSnapshot?.interactionId).toBe(card.id);
    expect(await t.notes()).toHaveLength(1);
  }, 120_000);

  it.each(["waits", "has failed"])("s3, but Cancelled while her yes's start %s: the yes stays called off when she takes the task up again", async when => {
    const t = await scenario();
    const card = await t.decide();
    if (when === "has failed") { await t.settle("listed"); await t.fall(); }
    for (const status of ["cancelled", "todo"]) await issueService(t.db).updateForCompany(t.issueId, t.companyId, { status, actorUserId: t.person });
    if (when === "waits") await t.settle("listed");
    await t.message();
    await t.drain();
    await t.age(card.id);
    await t.sweep();
    const [turn] = await t.turns();
    expect((await t.turns()).some(one => one.text.includes(check))).toBe(false);
    expect(turn?.text).toContain(past);
  }, 120_000);

  it("s2 in Ask mode: the answer carries nothing out, and the next working turn does", async () => {
    const t = await scenario(false, 1, true);
    await t.decide();
    await t.settle("listed");
    await t.fall();
    const mode = (workMode: string) => t.db.update(issues).set({ workMode }).where(eq(issues.id, t.issueId));
    await mode("ask");
    await t.message();
    await t.drain();
    expect((await t.turns()).at(-1)?.text).not.toContain(check);
    expect((await t.turns()).at(-1)?.text).toContain(waits);
    // The server's sweep doesn't order it in Ask mode either.
    await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '4 minutes'`, resolvedAt: sql`now() - interval '3 minutes'` }).where(eq(issueThreadInteractions.issueId, t.issueId));
    await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
    await t.drain();
    expect((await t.turns()).some(turn => turn.text.includes(check))).toBe(false);
    await mode("standard");
    await t.message();
    await t.drain();
    expect((await t.turns()).at(-1)?.text).toContain(check);
  }, 120_000);

  it.each(["in_progress", "in_review"])("recovery doesn't order the yes again after the turn that brought it along left the task %s", async status => {
    const t = await scenario();
    const card = await t.decide();
    await t.settle("listed");
    await t.fall();
    await t.message();
    await t.drain();
    expect((await t.turns()).at(-1)?.text).toContain(check);
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    await t.db.update(issueThreadInteractions).set({ createdAt: sql`now() - interval '4 minutes'`, resolvedAt: sql`now() - interval '3 minutes'` }).where(eq(issueThreadInteractions.id, card.id));
    await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
    await t.drain();
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1);
  }, 120_000);

  it("2b chat, then /new: the yes from before begins nothing in the new conversation", async () => {
    const t = await scenario(true);
    const card = await t.decide();
    await t.list(t.live, card.id);
    await t.settle("stop-lost");
    const reset = await t.say("/new");
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", idempotencyKey: `conversation-comment:${reset.id}`,
      requestedByActorType: "user", requestedByActorId: t.person, payload: { issueId: t.issueId, commentId: reset.id },
      contextSnapshot: { issueId: t.issueId, taskKey: t.issueId, commentId: reset.id, wakeCommentId: reset.id, wakeCommentIds: [reset.id], source: "issue.comment" } });
    await t.drain();
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]?.conversationBoundaryCommentId).toBe(reset.id);
    expect(await t.turns()).toHaveLength(0);
    await t.message();
    await t.drain();
    expect((await t.turns()).map(turn => turn.text.includes(check))).toEqual([false]);
  }, 120_000);

  it("s2 chat: a goal check that opens no turn doesn't count as the turn that brought the yes", async () => {
    const t = await scenario(true, 1, true);
    await t.decide();
    await t.settle("listed");
    await t.fall();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, status: "succeeded", runtimeMode: "native", invocationSource: "automation",
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: t.issueId, taskKey: t.issueId, resumeSessionGoalHeartbeat: true, skipIssueComment: true } });
    await t.message();
    await t.drain();
    expect((await t.turns()).at(-1)?.text).toContain(check);
  }, 120_000);

  it.each(["request_confirmation", "request_checkbox_confirmation"] as const)("%s: a saved result nobody can read stops no later turn and is no order", async kind => {
    const t = await scenario();
    const card = await t.decide(kind);
    await t.settle("listed");
    await t.fall();
    await t.db.update(issueThreadInteractions).set({ result: sql`${JSON.stringify(kind === "request_confirmation" ? { outcome: "accepted" } : { version: 1, outcome: "accepted", selectedOptionIds: ["march", "march"] })}::jsonb` })
      .where(eq(issueThreadInteractions.id, card.id));
    const before = (await t.runs()).length;
    for (let n = 0; n < 2; n++) { await t.message(); await t.drain(); }
    expect((await t.runs()).slice(before).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    await t.age(card.id);
    await t.sweep();
    expect((await t.runs()).slice(before).filter(run => run.contextSnapshot?.interactionId === card.id || run.status === "failed")).toEqual([]);
    const [first] = (await t.turns()).filter(turn => turn.text.includes("And check June.")), plain = first!.text.replaceAll("\\", "");
    expect(first?.text).toContain(waits);
    expect(plain.slice(plain.indexOf('"humanResponses":['), plain.indexOf('"unresolvedInteractionIds"'))).not.toContain(card.id);
  }, 120_000);

  it("a yes that never gets a turn of its own is not left to one", async () => {
    const t = await scenario();
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation",
      createdByAgentId: t.agentId, sourceRunId: t.earlierRuns[0], continuationPolicy: "none", title: "File the ledger?", payload: { version: 1, prompt: "File the ledger?" } }).returning();
    await t.page.post(`${t.path}/interactions/${card!.id}/accept`).send({}).expect(200);
    await t.settle("listed");
    await t.message();
    await t.drain();
    const [turn] = await t.turns();
    expect(turn?.text).not.toContain(leave);
    expect(turn?.text).toContain(card!.id);
  }, 120_000);

  it("5: reopens once into work, explains why without a message wake and checks the previous result", async () => {
    const t = await scenario();
    const earlier = await t.say("Check April too.");
    const card = await t.decide();
    await t.settle("lost");
    const states: string[] = [];
    t.hooks.beforeSelection = async run => {
      states.push(await t.status());
      if (states.length === 1) await t.list(run, card.id);
    };
    await t.wake(earlier.id);
    await t.drain();
    const turns = await t.turns();
    expect(turns[0]?.text).toContain(leave);
    expect(states[1]).toBe("in_progress");
    expect(turns[1]?.text).toContain(check);
    expect(turns).toHaveLength(2);
    expect(await t.notes()).toMatchObject([{ authorType: "system", authorUserId: null, authorAgentId: null }]);
    await t.heartbeat.resumeDeferredExecutionReceipts();
    await t.message();
    await t.drain();
    expect((await t.turns()).filter(turn => turn.text.includes(check))).toHaveLength(1);
    expect(await t.notes()).toHaveLength(1);
  }, 120_000);

  it.each(["done", "cancelled"])("5x: the person's %s after a yes stands", async status => {
    const t = await scenario();
    await t.decide();
    await t.page.patch(t.path).send({ status }).expect(200);
    await t.settle("lost");
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.status()).toBe(status);
    expect((await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))))).toHaveLength(0);
    expect(await t.turns()).toHaveLength(0);
    expect(await t.notes()).toHaveLength(0);
  }, 120_000);

  it("two confirmations: each own opening checks only its card, never the other or an old decision", async () => {
    const t = await scenario();
    const a = await t.decide(), b = await t.decide("request_checkbox_confirmation");
    await t.settle("listed");
    await t.drain();
    const own = (await t.turns()).filter(turn => turn.text.includes(check));
    // The note stands in the full framing and in the short form of a conversation that goes on.
    expect(own.map(turn => /This turn owns these accepted confirmations: ([^.]+)\./.exec(turn.text)?.[1])).toEqual([a.id, b.id]);
  }, 120_000);

  it.each(["request_confirmation", "ask_user_questions"] as const)("%s: a no or a question keeps the existing answer continuation", async kind => {
    const t = await scenario();
    await t.decide(kind, false);
    await t.settle("closed");
    await t.drain();
    const turns = await t.turns();
    expect(turns).toHaveLength(1);
    expect(turns[0]?.text).not.toContain(check);
    expect(await t.notes()).toHaveLength(0);
  }, 120_000);

  it("2b: an automatic follow-up after the lost save is not the person's message", async () => {
    const t = await scenario();
    const card = await t.decide();
    await t.list(t.live, card.id);
    await t.settle("stop-lost");
    await t.continueTask();
    await t.drain();
    const turns = await t.turns();
    expect(turns[0]?.text).toContain(leave);
    expect(turns).toHaveLength(1);
    // She has pressed Stop after her yes. So its own start doesn't go either, until she writes.
    await t.message();
    await t.drain();
    expect((await t.turns()).slice(1).map(turn => turn.text.includes(check))).toEqual([true]);
  }, 120_000);

  it("5: a failed first reopening cannot reopen the same completed task a second time", async () => {
    const t = await scenario();
    const card = await t.decide();
    // The state a previous reopen left behind: its stamped line survives even if
    // the provider failed and the same wake was left waiting for recovery.
    await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "system",
      clientRequestId: `confirmation-reopen:${card.id}`, body: reopened });
    await t.settle("closed");
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.status()).toBe("done");
    expect(await t.turns()).toHaveLength(0);
    expect(await t.notes()).toHaveLength(1);
  }, 120_000);

  it("an old consumed wake stays closed after a recovery sweep and a new message", async () => {
    const t = await scenario();
    const card = await t.decide();
    await t.list(t.live, card.id);
    await t.settle("listed");
    // Prior releases cancelled an acceptance after a read and a reply, without
    // a bound run. That receipt is the only lasting evidence of delivery.
    await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(),
      error: "Interaction response consumed by the successful live run" }).where(eq(agentWakeupRequests.id, (await card.wake()).id));
    vi.setSystemTime(Date.now() + 600_000);
    try {
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await t.drain();
    } finally { vi.useRealTimers(); }
    await t.message();
    await t.drain();
    expect((await t.runs()).some(run => run.contextSnapshot?.interactionId === card.id)).toBe(false);
    expect((await t.turns()).at(-1)?.text).not.toContain(leave);
    expect((await t.turns()).at(-1)?.text).not.toContain(check);
    expect(await card.queued()).toBeNull();
  }, 120_000);

  it("a read followed by a confirmed Stop stays settled in a long conversation", async () => {
    const t = await scenario(false, 1000);
    const card = await t.decide();
    await t.list(t.live, card.id);
    await t.settle("stopped");
    const samples: number[] = [];
    for (let i = 0; i < 21; i++) {
      const start = performance.now();
      expect(await card.queued()).toBeNull();
      samples.push(performance.now() - start);
    }
    console.log("1,000 runs, 1,000 messages: median queue lookup ms", samples.sort((a, b) => a - b)[10]);
  }, 120_000);
});
