import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, agentTaskSessions, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { steeredInputDeliveryRecords } from "../services/queued-comment-delivery.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerSteeredWakeReleaseWork, steeredWakeReleaseWork, PRESENTATION_GRACE_MS } from "../services/steered-wake-release-work.js";
import { recordSteeredWakeReleaseFailure, steeredWakeReleaseFailureCode } from "../services/steered-wake-release.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { decodeSteeredWakeReleaseScope } from "../services/steered-wake-release-notifications.js";
import { steeredReplyCoversSql } from "../services/steered-reply-coverage.js";
import { settleNativeTerminalWake } from "../services/native-runtime/native-run-projection.js";
import { registerDeferredReceiptWork } from "../services/heartbeat/deferred-receipt-work.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { settleConversationTurn } from "../services/agent-conversations.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { withOnlyKeptRunKeys } from "../services/tool-access/connections/content-cleaning.js";
import { readSteeredChatReplies } from "../services/native-runtime/native-steered-chat-replies.js";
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

  /**
   * A chat run that opened on ALPHA, with KIWI steered into its turn: the ACK is recorded on the run and KIWI's wake is cancelled, as the ACK leaves them. `end` says how the run ended and
   * `reply` when (if at all) the run saved a reply relative to the ACK.
   */
  /** The work's unscoped reload, read page by page (one company per page) until it finds the run or completes. */
  async function findEntry(runId: string) {
    const loader = steeredWakeReleaseWork(db);
    for (let page = 0; page < 10_000; page += 1) {
      const { rows, complete } = await loader.load();
      const hit = rows.find(row => row.id === runId);
      if (hit) return hit;
      if (complete) return undefined;
    }
    return undefined;
  }

  async function ended(input: { status: "succeeded" | "failed" | "cancelled"; reply?: "after_ack" | "before_ack" | "late_save_early_write" | "progress_note" | "failure_notice" | "none"; waiting?: boolean; second?: boolean; noEntryEvent?: boolean; task?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const t0 = new Date(Date.now() - 600_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Steered", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: input.task ? "Task" : "Chat", status: "in_progress", assigneeAgentId: agentId,
      ...(input.task ? {} : { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }) }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-30) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "KIWI", createdAt: at(30), updatedAt: at(30) });
    // A second message sent while the run works merges into the SAME deferred wake as the first (one wake, two comment ids): both are steered in under that one queue id.
    const plumId = randomUUID();
    if (input.second) await db.insert(issueComments).values({ id: plumId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "PLUM", createdAt: at(35), updatedAt: at(35) });
    const ackAt = at(60);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.status, runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: t0, startedAt: t0, finishedAt: at(120),
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId], conversationSessionGeneration: issue!.conversationSessionGeneration },
      resultJson: {} });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "committed" });
    // KIWI's own wake, as the ACK leaves it.
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30), finishedAt: ackAt,
      idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: input.second ? plumId : kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
        wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: input.second ? plumId : kiwiId, wakeCommentIds: input.second ? [plumId] : [kiwiId] } } }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [kiwiId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1",
      acknowledgedAt: ackAt.toISOString(), afterEventSeq: 91 },
      ...(input.second ? { [plumId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1", acknowledgedAt: ackAt.toISOString(), afterEventSeq: 92 } } : {}) } } }).where(eq(heartbeatRuns.id, runId));
    // The run's own events, as the Pi driver writes them: the steered message ENTERS the turn (item.started, a userMessage item named '<turn>:input:<comment>'), and a final reply is an
    // agentMessage item.completed on the final channel. Their ORDER says which reply the model wrote after it read the message; the comment's save time does not.
    const event = (seq: number, eventType: string, payload: Record<string, unknown>, itemId: string, secondsAfterStart: number) => db.insert(heartbeatRunEvents).values({
      companyId, runId, agentId, seq, eventType, sourceEventId: `${runId}:${seq}`, createdAt: at(secondsAfterStart),
      payload: { prpEvent: { turnId: "turn-1", itemId, payload } } });
    await event(1, "turn.started", {}, "turn-1", 1);
    const entered = (seq: number) => event(seq, "item.started", { kind: "userMessage" }, `turn-1:input:${kiwiId}`, 61);
    const finalMessage = (seq: number) => event(seq, "item.completed", { kind: "agentMessage", channel: "final", answers: [kiwiId] }, "turn-1:final", 62);
    if (input.noEntryEvent) { if (input.reply === "after_ack") await finalMessage(2); }
    else if (input.reply === "after_ack") { await entered(2); await finalMessage(3); }
    else if (input.reply === "before_ack" || input.reply === "late_save_early_write") { await finalMessage(2); await entered(3); }
    else await entered(2);
    if (input.second) await event(9, "item.started", { kind: "userMessage" }, `turn-1:input:${plumId}`, 61);
    if (input.reply && input.reply !== "none") {
      const [saved] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: runId,
        body: input.reply === "progress_note" ? "Still working on it." : input.reply === "failure_notice" ? "The Pi run failed before it completed." : "an answer", createdAt: input.reply === "before_ack" ? at(45) : at(90) }).returning();
      // The run's presentation decision attributes the reply to its source final (as the presentation records it).
      if (input.reply !== "progress_note" && input.reply !== "failure_notice") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1", chosenSource: "final_agent_message", commentAction: "create", commentId: saved!.id,
        sourceEventId: `${runId}:${input.reply === "after_ack" && !input.noEntryEvent ? 3 : 2}` } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
      // A progress note is written through the report_progress receipt: a status line, not the answer.
      if (input.reply === "progress_note") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ semanticToolReceipts: {
        r1: { operationId: "report_progress", result: { commentId: saved!.id } } } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    }
    // The run ended 'waiting' on a card it made: the chat is parked, as the product leaves it.
    if (input.waiting) await db.update(issues).set({ status: "in_review", conversationState: "waiting" }).where(eq(issues.id, issue!.id));
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issue!.id)))[0]?.sessionDisplayId ?? null,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never).releaseIssueExecution;
    const end = () => release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    /** A succeeded run whose reply was presented elsewhere (its own card): the presentation decision is recorded (none, if the run recorded no other), then the run's end. */
    const endDecided = async () => {
      await db.update(heartbeatRuns).set({ resultJson: sql`'{"presentationDecision":{"chosenSource":"none","commentAction":"none"}}'::jsonb || ${heartbeatRuns.resultJson}` }).where(eq(heartbeatRuns.id, runId));
      await end();
    };
    /** A succeeded run with NO presentation decision: the run's own end releases nothing (its reply may still be written); the scheduler's work decides it once the grace has passed. */
    const endAfterGrace = async () => {
      await end();
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - PRESENTATION_GRACE_MS - 60_000) }).where(eq(heartbeatRuns.id, runId));
      const entry = await findEntry(runId);
      if (entry) await steeredWakeReleaseWork(db).check(entry);
    };
    /** Another run of the same company ends (its own release is what retries a failed one). */
    const endOther = async () => {
      const otherId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: otherId, companyId, agentId, status: "succeeded", runtimeMode: "native", invocationSource: "on_demand", startedAt: t0, finishedAt: at(130) });
      await release({ companyId, runId: otherId, now: new Date(), suppressImmediateRecovery: true });
    };
    /** What owns KIWI now: a live (not cancelled/skipped/failed) wake that names it, or a run that was started for it. */
    const deliveries = async (commentId = kiwiId) => {
      const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue!.id}`,
          sql`(${agentWakeupRequests.payload}->>'commentId' = ${commentId} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${commentId})`));
      const live = wakes.filter(row => !["cancelled", "skipped", "failed"].includes(row.status));
      const startedRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`${heartbeatRuns.id} <> ${runId}`, sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${commentId} or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${commentId}`));
      return { live: live.length, runs: startedRuns.length, all: wakes.length, wakeId: wake!.id };
    };
    /** The chat's own settlement of the turn (what the run's end does for the conversation state). */
    const settle = async () => {
      const [row] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await settleConversationTurn(db, row!);
      const [state] = await db.select({ status: issues.status, conversationState: issues.conversationState }).from(issues).where(eq(issues.id, issue!.id));
      return state!;
    };
    return { end, endDecided, endAfterGrace, endOther, deliveries, wakeId: wake!.id, settle, kiwiId, plumId, runId, agentId, userId, at, companyId, issueId: issue!.id };
  }

  // A promoted wake is consumed into the run started for it: count the run when there is one, else the live wake.
  const owners = (d: { live: number; runs: number }) => (d.runs > 0 ? d.runs : d.live);

  it("two messages steered in under ONE merged wake, the run ending succeeded without a reply: each message keeps exactly one delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none", second: true });
    await f.endDecided();
    expect({ kiwi: owners(await f.deliveries(f.kiwiId)), plum: owners(await f.deliveries(f.plumId)) }).toEqual({ kiwi: 1, plum: 1 });
  }, 60_000);

  // The scheduler's owner of the release (steered-wake-release-work.ts): a run that ended with acknowledged steered messages and no recorded decision about them is decided here.
  const work = () => steeredWakeReleaseWork(db);
  const entryFor = (runId: string) => findEntry(runId);

  // The failure record is a fixed code, never an error's text (it can quote a connection string or a value).
  it("a release failure is recorded as a fixed code, never the error's text", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    await recordSteeredWakeReleaseFailure(db, { companyId: f.companyId, runId: f.runId, notify: false,
      error: new Error("connect ECONNREFUSED postgres://admin:hunter2-SECRET@db.internal:5432/app") });
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const text = JSON.stringify(run!.resultJson);
    expect({ leaked: text.includes("hunter2-SECRET") || text.includes("db.internal"),
      code: (run!.resultJson as { steeredWakeReleaseFailure?: { lastCode?: string } }).steeredWakeReleaseFailure?.lastCode })
      .toEqual({ leaked: false, code: "steered_wake_release_failed" });
  }, 60_000);

  it("a registered code-shaped value is neither a log code nor part of the failure history", async () => {
    const f = await ended({ status: "failed" });
    const value = `registered_${randomUUID().replaceAll("-", "")}`;
    await createRunSecretRedactionRegistry(db).register(f.companyId, f.runId, value);
    const error = new Error(value);
    await recordSteeredWakeReleaseFailure(db, { companyId: f.companyId, runId: f.runId, error, notify: false });
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect({ stored: JSON.stringify(run!.result).includes(value), logged: steeredWakeReleaseFailureCode(error) === value,
      forgedState: steeredWakeReleaseFailureCode(Object.assign(new Error("unrecognized"), { code: "VALUE" })) })
      .toEqual({ stored: false, logged: false, forgedState: "steered_wake_release_failed" });
  }, 60_000);

  // Every failure is kept: the first one, the last one and how many, not only the newest.
  it("a second release failure keeps the first one and counts both; a later success keeps the record as settled", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    await recordSteeredWakeReleaseFailure(db, { companyId: f.companyId, runId: f.runId, notify: false, error: new Error("lock_timeout"), now: new Date(Date.now() - 60_000) });
    await recordSteeredWakeReleaseFailure(db, { companyId: f.companyId, runId: f.runId, notify: false, error: new Error("connection_reset") });
    const read = async () => ((await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!
      .resultJson as { steeredWakeReleaseFailure?: Record<string, unknown> }).steeredWakeReleaseFailure;
    expect(await read()).toMatchObject({ firstCode: "lock_timeout", lastCode: "connection_reset", count: 2 });
    const entry = await entryFor(f.runId);
    expect(await work().check(entry!)).toBeNull();
    expect(owners(await f.deliveries())).toBe(1);
    expect(await read()).toMatchObject({ firstCode: "lock_timeout", count: 2, settledAt: expect.any(String) });
  }, 60_000);

  // A sequence survives rollback. Count the actual wake writes and give each one a distinct SQLSTATE.
  async function failRelease(f: Awaited<ReturnType<typeof ended>>) {
    const name = `fail_${f.wakeId.replaceAll("-", "")}`;
    await db.execute(sql.raw(`create sequence ${name}`));
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$
      begin raise exception 'release failed' using errcode = 'P' || lpad(nextval('${name}')::text, 4, '0'); end $$`));
    await db.execute(sql.raw(`create trigger ${name} before update on agent_wakeup_requests for each row
        when (new.id = '${f.wakeId}' and new.status = 'deferred_issue_execution') execute function ${name}()`));
    return async () => Number((await db.execute(sql.raw(`select last_value from ${name}`)))[0]!.last_value);
  }

  async function passes(f: Awaited<ReturnType<typeof ended>>) {
    const outcomes: string[] = [];
    for (let attempt = 0; attempt < 8; attempt++) {
      // A new worker each time, as after a restart.
      const worker = work();
      const { rows } = await worker.load({ companyId: f.companyId, runId: f.runId });
      outcomes.push(!rows.length ? "gone" : await worker.check(rows[0]!).then(next => next ? "kept" : "dropped", () => "threw"));
    }
    const notices = await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId),
      eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
    return { outcomes, notices: notices.map(n => ({ kind: n.presentation?.kind, body: n.body })) };
  }

  const stopped = {
    outcomes: ["threw", "threw", "threw", "threw", "dropped", "gone", "gone", "gone"],
    notices: [{ kind: "system_notice", body: expect.stringMatching(/follow-up.*send it again/i) }],
  };

  it("five failed releases leave one chat notice and preserve every failure", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    const writes = await failRelease(f);
    const result = await passes(f);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect({ ...result, writes: await writes(), failure: run!.resultJson?.steeredWakeReleaseFailure }).toMatchObject({
      ...stopped, writes: 5, failure: { count: 5, gaveUpAt: expect.any(String),
        history: [1, 2, 3, 4, 5].map(n => ({ code: `sqlstate_P000${n}`, at: expect.any(String) })) },
    });
  }, 60_000);

  it("a failed failure-record write cannot renew the release budget across restarts", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    const writes = await failRelease(f);
    await db.execute(sql`create sequence rejected_marks`);
    await db.execute(sql`create function reject_mark() returns trigger language plpgsql as $$
      begin perform nextval('rejected_marks'); raise exception 'failure record write rejected'; end $$`);
    await db.execute(sql.raw(`create trigger reject_mark before update on heartbeat_runs for each row
      when (new.id = '${f.runId}' and new.result_json->'steeredWakeReleaseFailure' is distinct from old.result_json->'steeredWakeReleaseFailure')
      execute function reject_mark()`));
    const result = await passes(f);
    const marks = Number((await db.execute(sql`select last_value from rejected_marks`))[0]!.last_value);
    expect({ ...result, writes: await writes(), marks }).toEqual({ ...stopped, writes: 5, marks: 5 });
    expect(await entryFor(f.runId)).toBeUndefined();
  }, 60_000);

  it("a failed release in B does not block A or let A's signal read or write B", async () => {
    const a = await ended({ status: "failed" }), b = await ended({ status: "failed" });
    const worker = work();
    const scope = (f: typeof a) => decodeSteeredWakeReleaseScope(JSON.stringify({ companyId: f.companyId, runId: f.runId }));
    const writes = await failRelease(b);
    await expect(worker.check((await worker.load(scope(b))).rows[0]!)).rejects.toThrow("sqlstate_P0001");
    const debug = db.$client.options.debug;
    const reads: boolean[] = [];
    db.$client.options.debug = (_, query, params) => {
      if (query.includes("heartbeat_runs")) reads.push(params.includes(a.companyId) && !params.includes(b.companyId));
    };
    try {
      expect((await worker.load({ companyId: a.companyId, runId: b.runId })).rows).toEqual([]);
      const { rows } = await worker.load(scope(a));
      expect(rows.map(row => row.id)).toEqual([a.runId]);
      await worker.check(rows[0]!);
    } finally { db.$client.options.debug = debug; }
    expect(reads.length).toBeGreaterThan(0);
    expect(reads.every(Boolean)).toBe(true);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, b.runId));
    expect(run!.resultJson?.steeredWakeReleaseFailure).toMatchObject({ count: 1 });
    expect([owners(await a.deliveries()), owners(await b.deliveries()), await writes()]).toEqual([1, 0, 1]);
    await db.execute(sql.raw(`alter table agent_wakeup_requests disable trigger fail_${b.wakeId.replaceAll("-", "")}`));
    await worker.check((await worker.load(scope(b))).rows[0]!);
    expect(owners(await b.deliveries())).toBe(1);
  }, 60_000);

  // The work's unscoped reload reads one company at a time: no query of it returns two companies' runs.
  it("the work's unscoped load returns one company's runs per page, and every page together covers each company", async () => {
    const a = await ended({ status: "failed", reply: "none" });
    const b = await ended({ status: "failed", reply: "none" });
    const pages: string[][] = [];
    const loader = work();
    for (let page = 0; page < 1000; page += 1) {
      const { rows, complete } = await loader.load();
      pages.push([...new Set(rows.map(row => row.companyId))]);
      if (complete) break;
    }
    const seen = new Set(pages.flat());
    expect({ mixed: pages.filter(companies => companies.length > 1).length, a: seen.has(a.companyId), b: seen.has(b.companyId) })
      .toEqual({ mixed: 0, a: true, b: true });
  }, 60_000);

  it("restart discovery never enumerates run owners without a company", async () => {
    const f = await ended({ status: "failed" });
    const directory = new Set((await db.select({ id: companies.id }).from(companies)).map(row => row.id));
    const debug = db.$client.options.debug;
    let unscoped = 0;
    db.$client.options.debug = (_, query, params) => {
      if (query.includes("heartbeat_runs") && !params.some(p => typeof p === "string" && directory.has(p))) unscoped++;
    };
    try { expect(await entryFor(f.runId)).toMatchObject({ companyId: f.companyId }); }
    finally { db.$client.options.debug = debug; }
    expect(unscoped).toBe(0);
  }, 60_000);

  it("a release that failed is retried by the scheduler's work, with no age limit, and its failure mark is settled once it succeeds", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    // The release at the run's end failed three days ago, and kept failing: only the failure mark was written, the wake is still cancelled.
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 3 * 86_400_000), updatedAt: new Date(Date.now() - 3 * 86_400_000),
      resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ steeredWakeReleaseFailure: { at: new Date().toISOString(), message: "connection reset" } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    expect(owners(await f.deliveries())).toBe(0);
    const entry = await entryFor(f.runId);
    expect(entry).toBeDefined();
    expect(await work().check(entry!)).toBeNull();
    expect(owners(await f.deliveries())).toBe(1);
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.resultJson).toHaveProperty(["steeredWakeReleaseFailure", "settledAt"]);
    expect(run!.resultJson).toHaveProperty("steeredWakeReviewed");
    expect(await entryFor(f.runId)).toBeUndefined();
  }, 60_000);

  it("registered with the scheduler's work coordinator, the work finds the run and releases the message by itself", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    expect(owners(await f.deliveries())).toBe(0);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => errors.push(error) });
    const registered = registerSteeredWakeReleaseWork(db, coordinator, () => true);
    try {
      await registered.ready;
      const deadline = Date.now() + 20_000;
      while (Date.now() < deadline && owners(await f.deliveries()) === 0) await new Promise(resolve => setTimeout(resolve, 200));
      expect(owners(await f.deliveries())).toBe(1);
      expect(errors).toEqual([]);
    } finally { await registered.stop?.(); await coordinator.stop(); }
  }, 60_000);

  it("a restart after the run's status commit but before its release: the succeeded run, its card-suppressed presentation recorded, still releases the message", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    // The presentation settled without a reply (the run's own card presents it) and the process stopped before the wake queue's release.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"presentationDecision":{"chosenSource":"none","commentAction":"none"}}'::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    expect(owners(await f.deliveries())).toBe(0);
    const entry = await entryFor(f.runId);
    expect(entry).toMatchObject({ immediate: true });
    await work().check(entry!);
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a succeeded run whose reply is not presented yet waits for it; after the grace it is decided too", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const waiting = await entryFor(f.runId);
    expect(waiting).toMatchObject({ immediate: false });
    expect(await work().check(waiting!)).toMatchObject({ id: f.runId, immediate: false });
    expect(owners(await f.deliveries())).toBe(0);
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - PRESENTATION_GRACE_MS - 60_000) }).where(eq(heartbeatRuns.id, f.runId));
    const due = await entryFor(f.runId);
    expect(due).toMatchObject({ immediate: true });
    await work().check(due!);
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a connection's Delete data keeps the run's decision about its steered messages: a decided run is not reopened", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    await work().check((await entryFor(f.runId))!);
    expect(await entryFor(f.runId)).toBeUndefined();
    // Delete data for a connection the run used keeps only the run's kept result keys (content-cleaning.ts withOnlyKeptRunKeys), as content-deletion.ts writes them.
    const [row] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const cleaned = withOnlyKeptRunKeys(row!.resultJson as Record<string, unknown>).value;
    await db.update(heartbeatRuns).set({ resultJson: cleaned }).where(eq(heartbeatRuns.id, f.runId));
    expect(cleaned).toHaveProperty("queuedSteeringAcknowledgements");
    expect(await entryFor(f.runId), "the decided run stays out of the release work's load").toBeUndefined();
    expect(owners(await f.deliveries()), "the answered message is not delivered again").toBe(0);
  }, 60_000);

  // The Pi driver lists, on each final text block, the steered messages that block answers (drained per block): an answer can be [B], then a tail with [].
  it("a final whose answer list is empty does not answer the message: only a list that names it does", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    // The block that answers KIWI, then a tail block with an empty list; the presentation takes the last final (the tail).
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 3, eventType: "item.completed",
      sourceEventId: `${f.runId}:3`, createdAt: f.at(62), payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:final-1", payload: { kind: "agentMessage", channel: "final", answers: [f.kiwiId] } } } });
    await withReply(f, { body: "And one more thing about the report.", savedAt: 90, final: { seq: 4, turnId: "turn-1", itemSuffix: "final-2", at: 63, answers: [] },
      decision: { chosenSource: "final_agent_message" } });
    await f.end();
    expect(owners(await f.deliveries()), "the empty tail does not retire the message").toBe(1);
  }, 60_000);

  it("a chat turn's blocks [opening], [KIWI], then an empty tail keep KIWI's block: the tail continues the block before it", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    const sessionId = randomUUID();
    const prp = (seq: number, itemId: string, payload: Record<string, unknown>) => ({ prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1,
      sourceEventId: `${f.runId}:${seq}`, runId: f.runId, normalizedSessionId: sessionId, turnId: "turn-1", sourceKind: "runner", eventType: "item.completed",
      itemId, payload: { ...payload, item: { id: itemId } } } });
    const rows = [
      { seq: 3, itemId: "turn-1:final-1", payload: { kind: "agentMessage", channel: "final", text: "Here is the summary you asked for.", answers: [] } },
      { seq: 62, itemId: `turn-1:input:${f.kiwiId}`, payload: { kind: "userMessage" } },
      { seq: 63, itemId: "turn-1:final-2", payload: { kind: "agentMessage", channel: "final", text: "KIWI: yes, the numbers are final.", answers: [f.kiwiId] } },
      { seq: 64, itemId: "turn-1:final-3", payload: { kind: "agentMessage", channel: "final", text: "I also attached the source table.", answers: [] } },
    ];
    // The fixture's own event rows stay; these are the run's native PRP rows for the same turn, after them.
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1, eventType: "turn.started", sourceEventId: `${f.runId}:1`,
      protocolSchemaVersion: 1, payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${f.runId}:1`, runId: f.runId,
        normalizedSessionId: sessionId, turnId: "turn-1", sourceKind: "runner", eventType: "turn.started", payload: {} } } });
    for (const row of rows) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: row.seq, eventType: "item.completed",
      sourceEventId: `${f.runId}:${row.seq}`, protocolSchemaVersion: 1, payload: prp(row.seq, row.itemId, row.payload) });
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [f.kiwiId]: { status: "acknowledged", queueId: f.wakeId, turnId: "turn-1",
      acknowledgedAt: f.at(60).toISOString(), afterEventSeq: 50 } } } }).where(eq(heartbeatRuns.id, f.runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const finals = await db.select({ seq: heartbeatRunEvents.seq, sourceEventId: heartbeatRunEvents.sourceEventId, protocolSchemaVersion: heartbeatRunEvents.protocolSchemaVersion,
      payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'agentMessage'`));
    const replies = await db.transaction(async tx => readSteeredChatReplies(tx as never, {
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, userId: f.userId, boundaryId: null, runId: f.runId, sessionId, turnId: "turn-1",
      contextSnapshot: run!.contextSnapshot, resultJson: run!.resultJson, terminalSourceEventId: `${f.runId}:64`, finals, proposedItemIds: new Set(),
      responseInput: { resultJson: {}, nativeFinalAnswer: true } as never }));
    expect(replies?.map(reply => [reply.text, reply.questionCommentIds])).toEqual([
      ["Here is the summary you asked for.", [(run!.contextSnapshot as { wakeCommentId: string }).wakeCommentId]],
      ["KIWI: yes, the numbers are final.", [f.kiwiId]],
      ["I also attached the source table.", [f.kiwiId]],
    ]);
  }, 60_000);

  it("the presentation grace is decided under the run's lock: a run re-finished after the work's read is not released early", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - PRESENTATION_GRACE_MS - 60_000) }).where(eq(heartbeatRuns.id, f.runId));
    const entry = await entryFor(f.runId);
    expect(entry).toMatchObject({ immediate: true });
    // Another writer commits between the work's read and the release's lock: the run's end is recorded again, now (its reply may still be presented).
    const racing = new Proxy(db, { get(target, property, receiver) {
      if (property !== "transaction") return Reflect.get(target, property, receiver);
      return async (...args: Parameters<typeof db.transaction>) => {
        await target.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
        return target.transaction(...args);
      };
    } });
    const next = await steeredWakeReleaseWork(racing as typeof db).check(entry!);
    expect(owners(await f.deliveries()), "nothing released inside the grace").toBe(0);
    expect(next, "the work keeps its entry, due when the new grace ends").toMatchObject({ id: f.runId, immediate: false });
    expect(await entryFor(f.runId), "the run is still undecided, so the work keeps it").toBeDefined();
  }, 60_000);

  it("a covered message is decided once and the run leaves the work's load", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    const entry = await entryFor(f.runId);
    expect(entry).toBeDefined();
    await work().check(entry!);
    expect(owners(await f.deliveries())).toBe(0);
    expect(await entryFor(f.runId)).toBeUndefined();
  }, 60_000);

  it("two messages under one merged wake, the run's reply covering only the first: the second keeps its delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none", second: true });
    // The first message's exact reply receipt covers it; the second has none.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: { r1: { commentId: randomUUID(), questionCommentIds: [f.kiwiId] } } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    await f.endDecided();
    expect(owners(await f.deliveries(f.plumId))).toBe(1);
  }, 60_000);

  it.each(["succeeded", "failed", "cancelled"] as const)("a %s run with the message acknowledged and no reply leaves exactly one delivery for it", async status => {
    const f = await ended({ status, reply: "none" });
    if (status === "succeeded") await f.endDecided(); else await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a run that ends waiting on its own card, with the message acknowledged and no reply, still leaves exactly one delivery for it", async () => {
    const f = await ended({ status: "succeeded", reply: "none", waiting: true });
    await f.endDecided();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a reply the run saved BEFORE the acknowledgement does not cover the message (it was written without seeing it)", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a final the model wrote BEFORE the message entered its turn does not cover it, even if the reply was saved after the acknowledgement", async () => {
    const f = await ended({ status: "succeeded", reply: "late_save_early_write" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("after the release, no passive handback counts the message as delivered, and a chat restart still owes it", async () => {
    // A reply the run saved BEFORE the acknowledgement: the run received the message, but that reply does not answer it.
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    const scope = { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: [f.kiwiId] };
    expect((await steeredInputDeliveryRecords(db, scope)).length).toBe(1);
    // The ACK records delivery, not an answer: KIWI is owed even before its wake is released.
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(f.kiwiId);
    await f.end();
    expect(await steeredInputDeliveryRecords(db, scope)).toEqual([]);
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(f.kiwiId);
  }, 60_000);

  it("the server's own failure notice, saved after the acknowledgement, is not an answer: the message keeps one delivery", async () => {
    const f = await ended({ status: "failed", reply: "failure_notice" });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ failureCause: "provider_process_killed" })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a message that never entered the turn is not covered by any reply of the run", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", noEntryEvent: true });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  /** Rows added to a run whose message KIWI entered the turn (seq 2, turn-1): a reply the run saved after the ACK, a final event, and the presentation decision. */
  async function withReply(f: Awaited<ReturnType<typeof ended>>, shape: { body: string; savedAt: number; final?: { seq: number; turnId: string; itemSuffix: string; at: number; answers?: string[] }; decision: Record<string, unknown> }) {
    const [saved] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: f.runId,
      body: shape.body, createdAt: f.at(shape.savedAt) }).returning();
    if (shape.final) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: shape.final.seq, eventType: "item.completed",
      sourceEventId: `${f.runId}:${shape.final.seq}`, createdAt: f.at(shape.final.at),
      payload: { prpEvent: { turnId: shape.final.turnId, itemId: `${shape.final.turnId}:${shape.final.itemSuffix}`, payload: { kind: "agentMessage", channel: "final", ...(shape.final.answers ? { answers: shape.final.answers } : {}) } } } });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: { schema: "paperclip.run_presentation_decision.v1", commentAction: "create",
      commentId: saved!.id, ...(shape.final ? { sourceEventId: `${f.runId}:${shape.final.seq}` } : {}), ...shape.decision } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
  }

  // A person's Stop owns every message its run had already taken (it stays in the thread, as the Stop's product rule says, and is not run again):
  // a confirmed Pi Stop can end the run succeeded with its 'Stopped.' final, and the release must not revive the message the Stop cut off.
  it("a Stop after the message entered the turn: the message is not revived, whether the Stop's run ended succeeded or cancelled", async () => {
    for (const status of ["succeeded", "cancelled"] as const) {
      const f = await ended({ status, reply: "none" });
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ personStop: { requestedAt: f.at(70).toISOString(), userId: f.userId } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      await withReply(f, { body: "Stopped.", savedAt: 90, final: { seq: 5, turnId: "turn-1", itemSuffix: "stopped", at: 72 }, decision: { chosenSource: "final_agent_message" } });
      await f.end();
      expect(owners(await f.deliveries()), `${status}: the Stop owns the message`).toBe(0);
    }
  }, 60_000);

  // Restoring a steered message's wake is for a bound chat only. An ordinary task's run can answer its input without a prose final (an accepted
  // semantic summary), and a restored wake there would deliver answered input again.
  it("an ordinary task's run: an acknowledged message is not given its wake back", async () => {
    const f = await ended({ status: "failed", reply: "none", task: true });
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
  }, 60_000);

  it("a message the Stop handed back to the stopper's input box is not reopened by the release (a real personStop)", async () => {
    const f = await ended({ status: "cancelled", reply: "none" });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ personStop: { requestedAt: f.at(50).toISOString(), userId: f.userId } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await settleProviderReturnedStopInput(db, run!, [f.kiwiId]);
    const [after] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect((after!.resultJson as { personStop: { returnedProvider?: string[] } }).personStop.returnedProvider).toEqual([f.kiwiId]);
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
  }, 60_000);

  it("another person's message the Stop admitted again as its own wake is not reopened a second time", async () => {
    const f = await ended({ status: "cancelled", reply: "none" });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ personStop: { requestedAt: f.at(50).toISOString(), userId: "the-stopper" } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await settleProviderReturnedStopInput(db, run!, [f.kiwiId]);
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a pure Stop marker final does not answer the message, even attributed to a final after the entry (with no Stop record to own the message)", async () => {
    const f = await ended({ status: "cancelled", reply: "none" });
    await withReply(f, { body: "Stopped.", savedAt: 90, final: { seq: 5, turnId: "turn-1", itemSuffix: "stopped", at: 62 }, decision: { chosenSource: "final_agent_message" } });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("an agent-saved comment the decision reused does not answer a message that entered AFTER it was saved", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await withReply(f, { body: "an earlier note that holds the answer", savedAt: 60.5, decision: { chosenSource: "existing_issue_comment" } });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a final of ANOTHER turn, after the entry, does not answer the message", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await withReply(f, { body: "an answer to a later turn", savedAt: 90, final: { seq: 6, turnId: "turn-2", itemSuffix: "m1", at: 70 }, decision: { chosenSource: "final_agent_message" } });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a reply with no recorded attribution (no decision) does not answer the message", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: f.runId, body: "an unattributed reply", createdAt: f.at(90) });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 7, eventType: "item.completed", sourceEventId: `${f.runId}:7`, createdAt: f.at(70),
      payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:m3", payload: { kind: "agentMessage", channel: "final" } } } });
    // No decision: the run's own end releases nothing (a late presentation could still answer it); the work decides it after the grace.
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
    await f.endAfterGrace();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a progress note saved after the acknowledgement is not an answer: the message keeps one delivery, with or without an entry event", async () => {
    for (const noEntryEvent of [false, true]) {
      const f = await ended({ status: "succeeded", reply: "progress_note", noEntryEvent });
      await f.endAfterGrace();
      expect(owners(await f.deliveries()), `noEntryEvent=${noEntryEvent}`).toBe(1);
    }
  }, 60_000);

  it("a progress note does not settle the chat: the steered message is still pending", async () => {
    const f = await ended({ status: "succeeded", reply: "progress_note" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);

  it("a reply naming the message AFTER the acknowledgement covers it: no second delivery (never answered twice)", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
  }, 60_000);

  it("the run's end releases the message ONCE: ending it again adds no delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await f.endDecided();
    await f.endDecided();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a reply naming the steered message after its acknowledgement settles the chat to waiting", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_review", conversationState: "waiting" });
  }, 60_000);

  it("a reply saved before the acknowledgement leaves the steered message pending: the chat keeps working", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);

  // The work is told of a run when the run becomes eligible AFTER the work was registered (a release that threw; a terminal status committed by a repair that does not release), not only
  // at startup. The registration here is on an EMPTY database scope: the run is created afterwards, as a run that ends while the server is up.
  async function withRegisteredWork(expectation: () => Promise<void>, extra?: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) => Promise<void>) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => { errors.push(error); } });
    const registered = registerSteeredWakeReleaseWork(db, coordinator, () => true);
    try {
      await registered.ready;
      await extra?.(coordinator);
      await expectation();
    } finally { await registered.stop?.(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }
  const eventually = async (check: () => Promise<boolean>, ms = 12_000) => {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline && !(await check())) await new Promise(resolve => setTimeout(resolve, 200));
    return check();
  };

  it("a run whose release FAILED after the work was registered is released by the work, without a restart", async () => {
    await withRegisteredWork(async () => {
      const f = await ended({ status: "failed", reply: "none" });
      // The release at the run's end threw: only the failure mark is written (it tells the work about the run).
      await recordSteeredWakeReleaseFailure(db, { companyId: f.companyId, runId: f.runId, error: new Error("connection reset") });
      expect(await eventually(async () => owners(await f.deliveries()) === 1)).toBe(true);
      const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(run!.resultJson).toHaveProperty("steeredWakeReviewed");
    });
  }, 60_000);

  it("a succeeded run projected by a repair (no release call) after the work was registered is released by the work", async () => {
    await withRegisteredWork(async () => {
      const f = await ended({ status: "succeeded", reply: "none" });
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"presentationDecision":{"chosenSource":"none","commentAction":"none"}}'::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      // The terminal projection every writer goes through (it settles the run's wake and tells the work).
      await db.transaction(async tx => { await settleNativeTerminalWake(tx as never, row!); });
      expect(await eventually(async () => owners(await f.deliveries()) === 1)).toBe(true);
    });
  }, 60_000);

  // The live completion path: run-completion.ts ends a run through the wake queue's release (releaseIssueExecutionAndPromote), not through the terminal projection, and its presentation
  // can fail (the decision is then never recorded). The release itself must tell the work about a run it cannot decide yet.
  it("a succeeded run whose presentation failed, ended through the live completion path's release, is decided by the registered work without a restart", async () => {
    await withRegisteredWork(async () => {
      const f = await ended({ status: "succeeded", reply: "none" });
      // Its end was committed long ago (the grace is over), and the presentation decision was never written.
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - PRESENTATION_GRACE_MS - 60_000) }).where(eq(heartbeatRuns.id, f.runId));
      await f.end();
      expect(await eventually(async () => owners(await f.deliveries()) === 1), "the message keeps its one delivery").toBe(true);
    });
  }, 60_000);

  it("a presentation decision recorded late tells the registered work, which decides the run at once", async () => {
    await withRegisteredWork(async () => {
      const f = await ended({ status: "succeeded", reply: "none" });
      // The run's end found no decision yet (inside its grace): nothing was released.
      await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
      await f.end();
      expect(owners(await f.deliveries())).toBe(0);
      // The presentation is decided now (no reply: the run's own card presents it), through the live writer.
      await recordRunPresentationDecision(db, { companyId: f.companyId, runId: f.runId, issueId: f.issueId,
        decision: { schema: "paperclip.run_presentation_decision.v1", chosenSource: "none", commentAction: "none", reasonCodes: [] } as never });
      expect(await eventually(async () => owners(await f.deliveries()) === 1), "decided without waiting for the grace").toBe(true);
    });
  }, 60_000);

  it("a release flips the cancelled wake to a saved one and tells the deferred-wake worker about it, so an idle chat is not left waiting for unrelated activity", async () => {
    const f = await ended({ status: "failed", reply: "none" });
    const resumed: Array<{ companyId?: string; requestId?: string }> = [];
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => { errors.push(error); } });
    // The production deferred-wake worker, registered over a database where the message's wake is still cancelled (nothing to find), with the promotion recorded.
    const deferred = registerDeferredReceiptWork(db, coordinator, {
      resume: async scope => { resumed.push({ companyId: scope.companyId, requestId: scope.requestId }); },
      settleTaskChat: async () => undefined, createNativeBatch: () => async () => undefined, schedulingSuppressed: async () => false,
    }, () => true);
    try {
      await deferred.ready;
      const entry = await entryFor(f.runId);
      expect(entry).toBeDefined();
      // The work's release (this check) is what changes the wake: the worker must hear of it from the release itself.
      await work().check(entry!);
      expect(await eventually(async () => resumed.some(scope => scope.requestId === f.wakeId))).toBe(true);
    } finally { await deferred.stop(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }, 60_000);

  it("a succeeded run released before its reply was presented releases nothing, and the late presentation is never answered twice", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    const [before] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const decision = (before!.resultJson as Record<string, unknown>).presentationDecision;
    // The reply is saved but its decision write failed: the run's own end finds no decision.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'presentationDecision'` }).where(eq(heartbeatRuns.id, f.runId));
    await f.end();
    expect(owners(await f.deliveries()), "nothing released while the decision is missing").toBe(0);
    // The late presentation lands: the reply covers the message, so the work decides it as covered.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: decision })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    const entry = await entryFor(f.runId);
    expect(entry).toBeDefined();
    await work().check(entry!);
    expect(owners(await f.deliveries()), "answered once, not twice").toBe(0);
    expect(await entryFor(f.runId)).toBeUndefined();
  }, 60_000);

  // Exact attribution: a reply covers a message only through a final that names it.
  it("an agent comment the decision reused, saved after the message entered, still does not answer it (no final names the message)", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await withReply(f, { body: "a note about the earlier question", savedAt: 90, decision: { chosenSource: "existing_issue_comment" } });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a final that lists the messages it answers covers only a listed one", async () => {
    const other = randomUUID();
    const notListed = await ended({ status: "succeeded", reply: "none" });
    await withReply(notListed, { body: "an answer to another message", savedAt: 90, final: { seq: 3, turnId: "turn-1", itemSuffix: "final", at: 62, answers: [other] }, decision: { chosenSource: "final_agent_message" } });
    await notListed.end();
    expect(owners(await notListed.deliveries()), "the final answers another message").toBe(1);
    const listed = await ended({ status: "succeeded", reply: "none" });
    await withReply(listed, { body: "the answer", savedAt: 90, final: { seq: 3, turnId: "turn-1", itemSuffix: "final", at: 62, answers: [listed.kiwiId] }, decision: { chosenSource: "final_agent_message" } });
    await listed.end();
    expect(owners(await listed.deliveries()), "the final names the message").toBe(0);
  }, 60_000);

  it("partial prose cut short by a person's Stop, ending in the marker under the original item, does not answer the message: the Stop owns it", async () => {
    const f = await ended({ status: "cancelled", reply: "none" });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"personStop":{"requestedAt":"2026-01-01T00:00:00Z"}}'::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    await withReply(f, { body: "I had started to look at the logs and\n\nStopped.", savedAt: 90, final: { seq: 3, turnId: "turn-1", itemSuffix: "final", at: 62 }, decision: { chosenSource: "final_agent_message" } });
    const [covered] = (await db.execute(sql`select ${steeredReplyCoversSql({ companyId: sql`${f.companyId}::uuid`, issueId: sql`${f.issueId}::uuid`, runId: sql`${f.runId}::uuid`,
      agentId: sql`${f.agentId}::uuid`, commentId: sql`${f.kiwiId}::text`, ackAt: sql`${f.at(60).toISOString()}::timestamptz` })} as covered`)) as unknown as Array<{ covered: boolean }>;
    expect(covered?.covered, "the cut prose is not an answer").toBe(false);
    await f.end();
    expect(owners(await f.deliveries()), "the Stop owns the message: not revived").toBe(0);
  }, 60_000);
});
