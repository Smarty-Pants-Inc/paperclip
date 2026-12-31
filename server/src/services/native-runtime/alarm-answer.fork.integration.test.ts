import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { expect, vi } from "vitest";
import { and, eq, like } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { sendAgentChatMessage } from "../agent-chat-messages.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

// HQ's own try has opened its Runner for a person's message in a chat, and no turn is reserved yet. The agent answers that
// message from the alarm's task: the try must end quietly, with the real Runner and its clean-up, and nothing may follow it.
describeEmbeddedPostgres("a chat's start whose message is answered while it opens", () => {
  const open = piConversationFixture();

  realProcessIt.each(["with work shared between servers", "on one server"])("ends without a turn, and the next message gets its turn in the same conversation (%s)", async how => {
    if (how.startsWith("with")) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const t = await open(), turns = async () => (await readFile(t.turns, "utf8")).trim().split("\n").length;
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active", responsibleUserId: t.owner }).where(eq(issues.id, t.issueId));
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: t.owner, status: "active", membershipRole: "owner" }).onConflictDoNothing();
    const say = async (body: string) => {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id], source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    };
    await say("Check April.");
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    const system = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(row => row.body);
    const before = await turns(), lines = await system(), resumed = (await t.opens()).length;
    t.edits.duringSetup = async () => {
      t.edits.duringSetup = undefined;
      const [asked] = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, "Are you there?"))), taskId = randomUUID();
      await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${Date.now() % 100_000}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: t.owner, originKind: "person_message_alarm", originId: t.agentId });
      await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId,
        details: { messageId: asked!.id, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
      const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: taskId, responsibleUserId: t.owner, startedAt: new Date(), contextSnapshot: { issueId: taskId } }).returning();
      await t.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, taskId));
      await sendAgentChatMessage(t.db, { companyId: t.companyId, agentId: t.agentId, runId: run!.id }, { body: "Yes, I'm here.", idempotencyKey: "answer" });
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await t.db.update(issues).set({ status: "done", completedAt: new Date(), executionRunId: null }).where(eq(issues.id, taskId));
    };
    await say("Are you there?");
    await t.drain();
    expect(t.edits.duringSetup, "the answer came while it opened").toBeUndefined();
    const ofChat = async () => (await t.runs()).filter(run => run.contextSnapshot?.issueId === t.issueId), opened = (await ofChat()).at(-1)!;
    expect.soft(opened).toMatchObject({ status: "cancelled", errorCode: "answered_from_alarm" });
    expect.soft((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, opened.id)))[0], "nobody holds it any more").toMatchObject({ phase: "terminal_failure", leaseOwner: null });
    const count = (await ofChat()).length;
    for (let round = 0; round < 2; round++) {
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.drain();
    }
    expect.soft([(await ofChat()).length, await turns()], "no other start and no turn").toEqual([count, before]);
    expect.soft(await system(), "nothing about it in the chat").toEqual(lines);
    expect.soft((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0], "the chat waits for her").toMatchObject({ status: "in_review", conversationState: "waiting" });
    const next = await say("Only July, please.");
    await t.drain();
    const last = (await ofChat()).at(-1)!;
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.contextSnapshot).toMatchObject({ wakeCommentId: next, wakeCommentIds: [next] });
    expect(await turns()).toBe(before + 1);
    const opens = (await t.opens()).slice(resumed - 1);
    expect(new Set(opens.slice(1).map(line => line.split(":")[0])), "the same conversation goes on").toEqual(new Set(["thread/resume"]));
    expect(await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId), like(activityLog.action, "issue.recovery%")))).toEqual([]);
  }, 180_000);

  realProcessIt.each(["while it waits for its place", "while it opens"])("keeps a start whole when one of its two messages is answered %s: one turn, and the open message is in it", async when => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const t = await open(), violet = "Check the violet ledger", orange = "Check the orange ledger";
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active", responsibleUserId: t.owner }).where(eq(issues.id, t.issueId));
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: t.owner, status: "active", membershipRole: "owner" }).onConflictDoNothing();
    const write = async (body: string) => (await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning())[0]!.id;
    const first = await write(violet), second = await write(orange);
    const answer = async () => {
      const taskId = randomUUID();
      await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${Date.now() % 100_000}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: t.owner, originKind: "person_message_alarm", originId: t.agentId });
      await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId,
        details: { messageId: first, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
      const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: taskId, responsibleUserId: t.owner, startedAt: new Date(), contextSnapshot: { issueId: taskId } }).returning();
      await t.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, taskId));
      await sendAgentChatMessage(t.db, { companyId: t.companyId, agentId: t.agentId, runId: run!.id }, { body: "The violet ledger is fine.", idempotencyKey: "answer" });
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await t.db.update(issues).set({ status: "done", completedAt: new Date(), executionRunId: null }).where(eq(issues.id, taskId));
    };
    const waits = when.includes("place");
    if (waits) t.edits.holdClaim = true;
    else t.edits.duringSetup = async () => { t.edits.duringSetup = undefined; await answer(); };
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: second },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: second, wakeCommentIds: [first, second], source: "issue.comment", wakeReason: "issue_commented" } });
    if (waits) {
      expect((await t.runs()).at(-1)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [first, second] } });
      await answer();
      t.edits.holdClaim = false;
    }
    for (let round = 0; round < 3; round++) { await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId }); await t.drain(); }
    const last = (await t.runs()).filter(run => run.contextSnapshot?.issueId === t.issueId).at(-1)!;
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.contextSnapshot).toMatchObject({ wakeCommentId: second, wakeCommentIds: [first, second] });
    const [turn, ...more] = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, last.id), eq(heartbeatRunEvents.eventType, "turn.submitted")));
    expect(more).toEqual([]);
    expect(String((turn!.payload as { prpEvent: { payload: { text: string } } }).prpEvent.payload.text)).toContain(orange);
    // Answered before the prompt was made: then it says that this one has been read already.
    if (waits) expect(String((turn!.payload as { prpEvent: { payload: { text: string } } }).prpEvent.payload.text)).toMatch(/already read this (comment|message)|readByEarlierTurn/);
    expect((await readFile(t.turns, "utf8")).trim().split("\n")).toHaveLength(2);
  }, 180_000);

  realProcessIt.each(["while that start opens", "before that start"])("lets the start for her next message go through at once when the first one, which a failed start had given back, is answered %s", async when => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const t = await open(), violet = "Check the violet ledger", orange = "Check the orange ledger";
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active", responsibleUserId: t.owner }).where(eq(issues.id, t.issueId));
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: t.owner, status: "active", membershipRole: "owner" }).onConflictDoNothing();
    const say = async (body: string) => {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id], source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    };
    const ofChat = async () => (await t.runs()).filter(run => run.contextSnapshot?.issueId === t.issueId);
    const kept = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), like(agentWakeupRequests.idempotencyKey, "continuous-unanswered:%"))));
    // Her first message's start falls before its turn, and HQ keeps the message for the next start.
    t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; throw new Error("no room on this machine"); };
    const first = await say(violet);
    await t.drain();
    expect((await ofChat()).at(-1)).toMatchObject({ status: "failed" });
    expect((await kept()).map(wake => [wake.status, wake.runId])).toEqual([["deferred_issue_execution", null]]);
    const answer = async () => {
      const taskId = randomUUID();
      // As a start of his own leaves him: at work, not in error.
      await t.db.update(agents).set({ status: "running" }).where(eq(agents.id, t.agentId));
      await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${Date.now() % 100_000}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: t.owner, originKind: "person_message_alarm", originId: t.agentId });
      await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId,
        details: { messageId: first, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
      const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: taskId, responsibleUserId: t.owner, startedAt: new Date(), contextSnapshot: { issueId: taskId } }).returning();
      await t.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, taskId));
      await sendAgentChatMessage(t.db, { companyId: t.companyId, agentId: t.agentId, runId: run!.id }, { body: "The violet ledger is fine.", idempotencyKey: "answer" });
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await t.db.update(issues).set({ status: "done", completedAt: new Date(), executionRunId: null }).where(eq(issues.id, taskId));
    };
    const before = (await ofChat()).length, opens = when.startsWith("while");
    let taken: unknown;
    if (opens) t.edits.duringSetup = async () => { t.edits.duringSetup = undefined; taken = (await ofChat()).at(-1)!.contextSnapshot?.parkedInputTaken; await answer(); };
    else await answer();
    const second = await say(orange);
    for (let round = 0; round < 3; round++) { await t.drain(); await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId }); }
    await t.drain();
    if (opens) expect(taken, "the start had taken her first message along").toMatchObject({ commentIds: [first] });
    const [start, ...more] = (await ofChat()).slice(before);
    expect([start!.status, start!.error, more.map(run => run.status)]).toEqual(["succeeded", null, []]);
    const asked = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"), eq(heartbeatRunEvents.runId, start!.id)));
    expect(asked).toHaveLength(1);
    expect(String((asked[0]!.payload as { prpEvent: { payload: { text: string } } }).prpEvent.payload.text)).toContain(orange);
    expect(start!.contextSnapshot).toMatchObject({ wakeCommentId: second });
    // Nothing of the first message is left that a later start would take along.
    expect((await kept()).map(wake => wake.status)).not.toContain("deferred_issue_execution");
    const last = await say("Check the green ledger");
    await t.drain();
    expect((await ofChat()).at(-1)).toMatchObject({ status: "succeeded", contextSnapshot: { wakeCommentId: last, wakeCommentIds: [last] } });
    expect(await ofChat()).toHaveLength(before + 2);
  }, 180_000);

  realProcessIt.each(["after the request for it was swept", "before the request for it is swept"])("asks the model once for the message that's still open, when HQ plans its own next try for it %s", async when => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const t = await open(), violet = "Check the violet ledger", orange = "Check the orange ledger";
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active", responsibleUserId: t.owner }).where(eq(issues.id, t.issueId));
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: t.owner, status: "active", membershipRole: "owner" }).onConflictDoNothing();
    const write = async (body: string) => (await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning())[0]!.id;
    t.edits.holdClaim = true;
    // The start for the first message fell before its turn. The next one took that message along.
    const first = await write(orange), at = new Date();
    const [fell] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "sandbox_start_failed", error: "sandbox_start_failed", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId, responsibleUserId: t.owner,
      createdAt: at, startedAt: at, finishedAt: at, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented", source: "issue.comment", commentId: first, wakeCommentId: first, wakeCommentIds: [first] } }).returning();
    await t.db.insert(nativeRunFinalizations).values({ runId: fell!.id, companyId: t.companyId, issueId: t.issueId, phase: "terminal_failure", attempt: 1, controllerGeneration: 0 });
    const second = await write(violet);
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: second },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: second, wakeCommentIds: [first, second], carriedQuestionCommentIds: [first], source: "issue.comment", wakeReason: "issue_commented", conversationSessionGeneration: 0 } });
    // As the chat's preparation leaves it (unheard-chat-messages.fork.ts).
    const mixed = (await t.runs()).at(-1)!;
    await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...mixed.contextSnapshot, carriedQuestionCommentIds: [first], conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, mixed.id));
    const plans = async () => {
      await t.heartbeat.scheduleBoundedRetry(fell!.id, { random: () => 0 });
      await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 600_000));
    }, sweeps = () => t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    const taskId = randomUUID();
    await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${Date.now() % 100_000}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: t.owner, originKind: "person_message_alarm", originId: t.agentId });
    await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId,
      details: { messageId: second, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
    const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: taskId, responsibleUserId: t.owner, startedAt: new Date(), contextSnapshot: { issueId: taskId } }).returning();
    await t.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, taskId));
    await sendAgentChatMessage(t.db, { companyId: t.companyId, agentId: t.agentId, runId: run!.id }, { body: "The violet ledger is fine.", idempotencyKey: "answer" });
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await t.db.update(issues).set({ status: "done", completedAt: new Date(), executionRunId: null }).where(eq(issues.id, taskId));
    const waits = async () => (await t.runs()).filter(row => row.contextSnapshot?.issueId === t.issueId && ["queued", "scheduled_retry"].includes(row.status)).length
      + (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).filter(row => JSON.stringify(row.payload).includes(first)).length;
    if (when.startsWith("after")) { await sweeps(); await plans(); } else if (when.startsWith("before")) { await plans(); await sweeps(); }
    expect(await waits(), "one way for it, not two").toBe(1);
    t.edits.holdClaim = false;
    for (let round = 0; round < 4; round++) { await sweeps(); await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 600_000)); await t.drain(); }
    const sent = (await t.db.select({ runId: heartbeatRunEvents.runId, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
      .where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRunEvents.eventType, "turn.submitted")))).filter(row => row.runId !== t.first.id).map(row => String((row.payload as { prpEvent: { payload: { text: string } } }).prpEvent.payload.text));
    expect(sent).toHaveLength(1);
    expect(sent[0]).toContain(orange);
  }, 180_000);
});
