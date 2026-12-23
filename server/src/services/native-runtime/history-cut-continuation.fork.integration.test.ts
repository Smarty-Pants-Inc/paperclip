// test-budget:allow-standalone-db: the native Pi fixture owns the Runner, controller and session database.
// Fork: the Pi driver ends its own turn when a part of the conversation's history could not be sealed in time. It sends
// one fixed notice and then a plain 'cancelled' (or, when its last save fails too, 'failed'). Nobody stopped the work, so
// Paperclip continues it itself: once, in the same conversation, whatever else the task waits for, and never after a Stop.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, chatConversations, chatEndpoints, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeRunFinalizations,
  issueTreeHolds, statusDecisions, toolApplications, toolConnections } from "@paperclipai/db";
import { attentionService } from "../attention.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { wakeWaitersOfStalledIssues } from "../recovery/blocker-stall-wakeups.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("a turn that the history guard ended", () => {
  const open = piConversationFixture();
  type Task = Awaited<ReturnType<typeof open>>;
  const MINUTE = 60_000;

  /** The task's next turn ends by the guard. Returns its run once everything the server does at once is done. */
  async function cut(t: Task, mode: "cut" | "cut-unsaved" = "cut", start: () => Promise<unknown> = t.wake) {
    await writeFile(t.mode, mode);
    const known = new Set((await t.runs()).filter(run => run.status !== "scheduled_retry").map(run => run.id));
    await start();
    const run = (await t.runs()).findLast(run => !known.has(run.id) && run.status !== "scheduled_retry")!;
    const [notice] = await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "provider.notice.recorded")));
    expect(notice?.payload).toMatchObject({ prpEvent: { sourceKind: "runner", payload: { category: "warning", scope: "turn",
      summary: "pi_history_boundary:seal_tool_call:deadline_7500ms" } } });
    expect(run.status).toBe(mode === "cut" ? "cancelled" : "failed");
    await writeFile(t.mode, "ok");
    return run;
  }
  const task = async (t: Task) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const reason = async (t: Task, runId: string) => (await t.db.select({ code: statusDecisions.reasonCode }).from(nativeRunFinalizations)
    .innerJoin(statusDecisions, eq(statusDecisions.id, nativeRunFinalizations.decisionId)).where(eq(nativeRunFinalizations.runId, runId)))[0]?.code;
  const blockedOnce = async (t: Task, run: { id: string }) => (await t.db.select().from(activityLog).where(and(
    eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.updated"), eq(activityLog.runId, run.id)))
    .orderBy(asc(activityLog.createdAt))).map(row => row.details?.status).filter(status => status === "blocked").length;
  /** What the server starts by itself within a minute, with nobody acting. */
  async function aMinuteLater(t: Task) {
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + MINUTE));
    return t.drain();
  }

  const waiting = async (t: Task) => (await t.runs()).filter(run => run.status === "scheduled_retry");
  const secondsToGo = (run: { createdAt: Date; scheduledRetryAt: Date | null }) =>
    Math.round((run.scheduledRetryAt!.getTime() - run.createdAt.getTime()) / 1_000);
  const lines = async (t: Task) => (await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId),
    eq(activityLog.action, "issue.history_cut_continued"))));

  realProcessIt.each(["task", "external chat", "agent chat", "timer ahead", "open subtask"])(
    "goes on by itself once within a minute, in the same conversation: %s", async kind => {
      const t = await open(kind === "agent chat" ? "chat" : undefined);
      const timer = new Date(Date.now() + 600 * MINUTE);
      if (kind === "external chat") await t.db.update(issues).set({ originKind: "chat_channel" }).where(eq(issues.id, t.issueId));
      if (kind === "timer ahead") await t.db.update(issues).set({ monitorNextCheckAt: timer }).where(eq(issues.id, t.issueId));
      if (kind === "open subtask") await t.db.insert(issues).values({ id: randomUUID(), companyId: t.companyId, parentId: t.issueId,
        title: "Check April", status: "todo", priority: "medium", responsibleUserId: t.owner });
      const run = await cut(t);
      expect.soft(await blockedOnce(t, run), "the task never turns blocked").toBe(0);
      expect.soft((await task(t)).status).toBe("in_progress");
      expect.soft(await t.holds()).toEqual([]);
      expect.soft(await lines(t), "the task says it once").toMatchObject([{ runId: run.id, actorType: "system" }]);
      const runs = await aMinuteLater(t);
      expect(runs.length, `runs after a minute (decision ${await reason(t, run.id)})`).toBe(3);
      expect(runs[2]).toMatchObject({ status: "succeeded", retryOfRunId: run.id });
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      if (kind === "timer ahead") expect((await task(t)).monitorNextCheckAt).toEqual(timer);
      expect(await aMinuteLater(t), "once").toHaveLength(3);
    }, 90_000);

  realProcessIt("goes on the same way when the last save failed too", async () => {
    const t = await open();
    const run = await cut(t, "cut-unsaved");
    expect.soft(await blockedOnce(t, run)).toBe(0);
    const runs = await aMinuteLater(t);
    expect(runs, `decision ${await reason(t, run.id)}`).toHaveLength(3);
    expect(runs[2], runs[2]?.error ?? "continued").toMatchObject({ status: "succeeded" });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 90_000);

  realProcessIt("waits longer after each cut in a row, then a person and the parent task's agent hear why", async () => {
    // With its own folder, as a task has it: a Retry of a task without one opens a new folder, and with it a new conversation.
    const t = await open(undefined, true);
    const lead = randomUUID(), parentId = randomUUID();
    await t.db.insert(agents).values({ id: lead, companyId: t.companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process" });
    await t.db.insert(issues).values({ id: parentId, companyId: t.companyId, title: "Close the quarter", status: "in_progress", priority: "medium",
      assigneeAgentId: lead, responsibleUserId: t.owner });
    await t.db.update(issues).set({ parentId }).where(eq(issues.id, t.issueId));
    await cut(t);
    for (const seconds of [5, 120, 600]) {
      const [next, ...more] = await waiting(t);
      expect(more).toEqual([]);
      expect(secondsToGo(next!)).toBe(seconds);
      await t.heartbeat.promoteDueScheduledRetries(new Date(next!.scheduledRetryAt!.getTime() - 1_000));
      expect(await waiting(t), "not earlier").toHaveLength(1);
      await cut(t, seconds === 120 ? "cut-unsaved" : "cut", async () => {
        await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!);
        await t.drain();
      });
    }
    expect(await waiting(t)).toEqual([]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
      action:
      expect.stringMatching(/^This conversation couldn\u2019t be saved in time, four times in the last hour\. .*Press Retry to continue\. .*create a new task that links to this one/) } });
    expect((await lines(t)).map(line => [line.details?.attempt, typeof line.details?.waitsUntil]).sort()).toEqual([[1, "undefined"], [2, "string"], [3, "string"]]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\n".repeat(5));
    // The person sees one card with that reason, and Retry goes on in the same conversation.
    const feed = await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" });
    expect.soft(feed.items.filter(item => item.dedupKey.startsWith(`blocked-owner:${t.issueId}:`))).toHaveLength(1);
    const last4 = (await t.runs()).at(-1)!;
    expect.soft(feed.items.filter(item => item.sourceKind === "recovery_action")).toEqual([]);
    const told: { agentId: string; stall: unknown }[] = [];
    const tell = () => wakeWaitersOfStalledIssues(t.db, async (agentId, wake) => { told.push({ agentId, stall: wake.contextSnapshot.blockerStall }); return { id: "told" }; },
      { companyId: t.companyId, issueId: t.issueId });
    await tell();
    expect.soft(told).toMatchObject([{ agentId: lead, stall: { stalledIssueId: t.issueId, relation: "child",
      recoveryAction: { nextAction: (await task(t)).unblockDescriptor!.action } } }]);
    expect.soft(await taskInterruptionPresentation(t.db, await task(t))).toMatchObject({ state: "failed", canRetry: true, observedRunId: last4.id,
      historyCutStop: { cuts: 4, lastSavedAt: expect.stringMatching(/^\d{4}-.*Z$/), place: "task" } });
    // Retry goes on in the same conversation, also when the last cut lost its save, and again when it is pressed a second time.
    const press = async () => {
      const observed = (await t.runs()).at(-1)!;
      const pressed = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId: observed.id });
      expect(pressed.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, pressed.requestId!);
      await t.drain();
    };
    await cut(t, "cut", press);
    for (const mode of ["cut", "cut", "cut-unsaved"] as const) {
      const [next] = await waiting(t);
      await cut(t, mode, async () => { await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!); await t.drain(); });
    }
    expect((await task(t)).status).toBe("blocked");
    await press();
    const last = (await t.runs()).at(-1);
    expect(last?.status, last?.error ?? "retried").toBe("succeeded");
    expect(new Set((await t.opens()).slice(1))).toEqual(new Set([t.resume]));
  }, 180_000);

  realProcessIt("repeats a continuation whose start failed the ordinary way, in the same conversation", async () => {
    const t = await open();
    await cut(t);
    const [next] = await waiting(t);
    await writeFile(t.mode, "exit");
    await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!);
    const failed = (await t.drain()).find(run => run.id === next!.id);
    expect(failed?.status).toBe("failed");
    expect.soft((await task(t)).unblockDescriptor ?? null).toBeNull();
    await writeFile(t.mode, "ok");
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const last = (await t.drain()).at(-1);
    expect(last?.status, `${last?.errorCode} ${last?.error}`).toBe("succeeded");
    expect(last?.id).not.toBe(next!.id);
    expect(new Set((await t.opens()).slice(1))).toEqual(new Set([t.resume]));
  }, 120_000);

  realProcessIt("a pause during the wait keeps the task paused, not blocked", async () => {
    const t = await open();
    await cut(t);
    await t.db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" });
    const runs = await aMinuteLater(t);
    expect(runs.filter(run => !["succeeded", "cancelled"].includes(run.status))).toEqual([]);
    expect(await task(t)).toMatchObject({ status: "in_progress" });
    expect((await task(t)).unblockDescriptor ?? null).toBeNull();
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 90_000);

  realProcessIt.each(["outside chat", "agent chat"])("after the fourth cut a message goes on in the same conversation: %s", async kind => {
    const outside = kind === "outside chat";
    const t = await (outside ? open() : open("chat", true));
    if (outside) {
      await t.db.update(issues).set({ originKind: "chat_channel" }).where(eq(issues.id, t.issueId));
      const [application] = await t.db.insert(toolApplications).values({ companyId: t.companyId, name: "Chat", type: "mcp_http" }).returning();
      const [connection] = await t.db.insert(toolConnections).values({ companyId: t.companyId, applicationId: application!.id, uid: randomUUID(),
        name: "Chat", transport: "rest_api" }).returning();
      const [endpoint] = await t.db.insert(chatEndpoints).values({ companyId: t.companyId, connectionId: connection!.id, provider: "slack",
        publicId: randomUUID(), assignedAgentId: t.agentId, status: "active" }).returning();
      await t.db.insert(chatConversations).values({ companyId: t.companyId, endpointId: endpoint!.id, issueId: t.issueId,
        externalConversationId: randomUUID(), externalThreadId: randomUUID(), externalLabel: "#general", state: "active" });
    }
    await cut(t);
    for (let again = 0; again < 3; again++) {
      const [next] = await waiting(t);
      await cut(t, "cut", async () => { await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!); await t.drain(); });
    }
    const stopped = await task(t);
    expect(stopped).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringContaining(
      outside ? "Send a message to continue. " : "Press Retry to continue. ") } });
    expect(stopped.unblockDescriptor!.action.endsWith(outside ? "says what\u2019s left to do." : "type /new to start a fresh session, and say what\u2019s left to do.")).toBe(true);
    const last = (await message(t)).at(-1);
    expect(last?.status, last?.error ?? "answered").toBe("succeeded");
    // The agent's own chat quotes a message a second time in every prompt, also when nothing was cut.
    expect((await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").at(-1)).toBe(outside ? "1" : "2");
    expect(new Set((await t.opens()).slice(1))).toEqual(new Set([t.resume]));
  }, 180_000);

  /** A turn of this conversation that the guard ended so long ago. */
  async function earlierCut(t: Task, minutes: number) {
    const [like] = (await t.runs()).filter(run => run.status === "cancelled" && run.nativeSessionId);
    const [notice] = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, like!.id), eq(heartbeatRunEvents.eventType, "provider.notice.recorded")));
    const id = randomUUID(), at = new Date(Date.now() - minutes * MINUTE);
    await t.db.insert(heartbeatRuns).values({ ...like!, id, wakeupRequestId: null, runnerInstanceId: null, retryOfRunId: null, createdAt: at, startedAt: at, finishedAt: at });
    const { id: _id, ...event } = notice!;
    await t.db.insert(heartbeatRunEvents).values({ ...event, runId: id, sourceInstanceId: null, sourceEventId: null, sourceSeq: null } as never);
    return id;
  }

  realProcessIt("does not count a cut that is more than an hour old", async () => {
    const t = await open();
    await cut(t);
    const [first] = await waiting(t);
    // Two more cuts of the last hour and a bit, older than the one above.
    for (const minutes of [62, 61]) await earlierCut(t, minutes);
    await cut(t, "cut", async () => { await t.heartbeat.promoteDueScheduledRetries(first!.scheduledRetryAt!); await t.drain(); });
    const [next] = await waiting(t);
    expect(secondsToGo(next!), "only the one before").toBe(120);
    expect((await task(t)).status).toBe("in_progress");
  }, 90_000);

  /** A sub-task is done, and its report waits to start the parent's next turn. */
  async function report(t: Task) {
    const child = randomUUID();
    await t.db.insert(issues).values({ id: child, companyId: t.companyId, parentId: t.issueId, status: "done", title: "Check April" });
    await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_children_completed", status: "queued", requestedByActorType: "system", requestedByActorId: "native-status-committer",
      payload: { issueId: t.issueId, completedChildIssueId: child, _paperclipWakeContext: { issueId: t.issueId, wakeReason: "issue_children_completed",
        nativeChildCompletionDecisionId: randomUUID(), completedChildIssueId: child,
        childIssueSummaries: [{ id: child, title: "Check April", status: "done", summary: "April is in." }] } } });
  }

  realProcessIt.each(["a sub-task's report", "a person's message"])("the cuts before count on, unless a person started the turn: %s", async kind => {
    const t = await open(undefined, true);
    await cut(t);
    await cut(t, "cut", async () => { await t.heartbeat.promoteDueScheduledRetries((await waiting(t))[0]!.scheduledRetryAt!); await t.drain(); });
    expect(secondsToGo((await waiting(t))[0]!)).toBe(120);
    const third = await cut(t, "cut", kind === "a person's message" ? () => message(t) : async () => {
      await report(t);
      // The report takes the continuation's place, is handed over, and its own run starts.
      await t.heartbeat.promoteDueScheduledRetries((await waiting(t))[0]!.scheduledRetryAt!);
      await t.drain();
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      await t.drain(); await t.drain();
    });
    expect(third.scheduledRetryReason).not.toBe("pi_history_cut");
    expect(secondsToGo((await waiting(t))[0]!)).toBe(kind === "a person's message" ? 5 : 600);
    // The limit begins again with the person. What the page says does not: these are all cuts of the last hour.
    for (let more = kind === "a person's message" ? 3 : 1; more > 0; more -= 1)
      await cut(t, "cut", async () => { await t.heartbeat.promoteDueScheduledRetries((await waiting(t))[0]!.scheduledRetryAt!); await t.drain(); });
    expect(await waiting(t)).toEqual([]);
    expect((await taskInterruptionPresentation(t.db, await task(t)))?.historyCutStop?.cuts).toBe(kind === "a person's message" ? 6 : 4);
  }, 120_000);

  realProcessIt("keeps what the page says together with the block, and names no save of another conversation", async () => {
    const t = await open(undefined, true);
    // The first run saved its own conversation; this task has since begun a new one, which was never saved.
    await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    const transact = t.db.transaction.bind(t.db);
    let withBlock: unknown;
    t.db.transaction = (async (...args: unknown[]) => {
      const value = await (transact as (...a: unknown[]) => Promise<{ issue?: { id: string; status: string }; decision?: { runId: string } } | undefined>)(...args);
      // The server could stop right here: after the block, before the run's own row says how it ended.
      if (value?.issue?.id === t.issueId && value.issue.status === "blocked" && value.decision?.runId)
        withBlock ??= { stop: (await t.runs()).find(run => run.id === value.decision!.runId)?.resultJson?.historyCutStop ?? null };
      return value;
    }) as typeof t.db.transaction;
    try {
      await cut(t, "cut-unsaved");
      for (let more = 0; more < 3; more += 1)
        await cut(t, "cut-unsaved", async () => { await t.heartbeat.promoteDueScheduledRetries((await waiting(t))[0]!.scheduledRetryAt!); await t.drain(); });
    } finally { t.db.transaction = transact; }
    expect((await task(t)).status).toBe("blocked");
    expect(withBlock).toEqual({ stop: { cuts: 4, place: "task", lastSavedAt: null } });
    expect((await taskInterruptionPresentation(t.db, await task(t)))?.historyCutStop).toEqual({ cuts: 4, place: "task", lastSavedAt: null });
  }, 120_000);

  /** A person's message as the task's page sends it. */
  async function message(t: Task) {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner,
      body: "Check the violet ledger" }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return t.drain();
  }

  realProcessIt("a person's message during the wait starts at once and is the continuation", async () => {
    const t = await open();
    await cut(t);
    const [next] = await waiting(t);
    const runs = await message(t);
    expect.soft(runs.map(run => run.status)).toEqual(["succeeded", "cancelled", "cancelled", "succeeded"]);
    expect.soft(runs.find(run => run.id === next!.id)?.status).toBe("cancelled");
    // That run hears where the stopped turn stood, in the withdrawn continuation's words.
    expect.soft(JSON.stringify(runs[3]?.runnerProfileJson)).toContain("the conversation could not be saved in time");
    expect.soft((await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").at(-1)).toBe("1");
    expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    await aMinuteLater(t);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\nturn\n");
  }, 90_000);

  realProcessIt("a sub-task's report that comes while the continuation opens takes its place, and the task never turns blocked", async () => {
    const t = await open();
    await cut(t);
    const [next] = await waiting(t);
    // The run is the executor's, and no turn is reserved yet.
    t.edits.duringSetup = async () => {
      t.edits.duringSetup = undefined;
      await report(t);
    };
    await t.heartbeat.promoteDueScheduledRetries(next!.scheduledRetryAt!);
    await t.drain();
    expect(t.edits.duringSetup, "the report came while it opened").toBeUndefined();
    expect.soft((await t.runs()).find(run => run.id === next!.id)?.status).toBe("cancelled");
    // The report's own run can be over by now.
    expect.soft((await task(t)).status).not.toBe("blocked");
    expect.soft(await t.holds()).toEqual([]);
    await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
    // One round hands the report over, the next one starts its run.
    await t.drain();
    const last = (await t.drain()).at(-1)!;
    expect(last.id).not.toBe(next!.id);
    expect(last.status, last.error ?? "went on").toBe("succeeded");
    expect(JSON.stringify(last.contextSnapshot)).toContain("April is in.");
    expect(new Set((await t.opens()).slice(1))).toEqual(new Set([t.resume]));
  }, 90_000);

  realProcessIt("leaves the next step to the person whose answer the agent waits for", async () => {
    const t = await open();
    await writeFile(t.mode, "cut-held");
    const waking = t.wake();
    await waitForCondition("the turn is running", async () => existsSync(join(t.root, "held")));
    const [held] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
    await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, sourceRunId: held!.id,
      createdByAgentId: t.agentId, kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only", title: "Choose format",
      payload: { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
        options: [{ id: "text", label: "Text" }] }] } });
    await writeFile(join(t.root, "release"), "");
    await waking;
    await writeFile(t.mode, "ok");
    expect.soft(await blockedOnce(t, held!)).toBe(0);
    expect.soft((await task(t)).status).toBe("in_review");
    expect(await aMinuteLater(t), `decision ${await reason(t, held!.id)}`).toHaveLength(2);
  }, 90_000);

  realProcessIt("does not take the agent's own words, or a warning that quotes them, for the guard's notice", async () => {
    const t = await open();
    await writeFile(t.mode, "cut-quoted");
    const [, run] = await t.wake();
    expect(run?.status).toBe("cancelled");
    expect((await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run!.id),
      eq(heartbeatRunEvents.eventType, "provider.notice.recorded")))).map(event => JSON.stringify(event.payload)).join()).toContain("Saved after pi_history_boundary:");
    expect(await reason(t, run!.id)).not.toBe("pi_history_cut");
    expect(await waiting(t)).toEqual([]);
    expect(await lines(t)).toEqual([]);
  }, 90_000);

  realProcessIt("stays with the person after a Stop that met the guard's end", async () => {
    const t = await open();
    await writeFile(t.mode, "cut-held");
    const waking = t.wake();
    await waitForCondition("the turn is running", async () => existsSync(join(t.root, "held")));
    const [held] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
    // The mark that the Stop route writes on a live Pi run before it interrupts the turn.
    await t.db.update(heartbeatRuns).set({ resultJson: { ...held!.resultJson,
      personStop: { requestedAt: new Date().toISOString(), userId: t.owner } } }).where(eq(heartbeatRuns.id, held!.id));
    await writeFile(join(t.root, "release"), "");
    await waking;
    await writeFile(t.mode, "ok");
    expect(await aMinuteLater(t)).toHaveLength(2);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 90_000);
});
