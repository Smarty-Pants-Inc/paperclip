import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";

// Real code on a real database, with cross-process work ON (the split controller, the primary deployment), and NO mock. A database holds no live provider session, so a steer is never SENT here: where a message
// is delivered, it is delivered the way the product re-drives a delivery it already made: the provider's own acknowledgement of the message is on the run's event log (a recorded receipt), and the real
// delivery step returns it without asking the provider again. A message with no such record is refused by the real steering step (no provider session is attached), which is the refusal the drain skips past.
process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
const { steerCommittedQueuedComment } = await import("../modules/wake-queue/index.js");
const { findAutomaticSteeringHead, readBoardQueuedComments } = await import("../modules/wake-queue/adapters/queued-comment-board-postgres.js");
const { currentControllerBootId } = await import("../services/controller-process-identity.js");
const { releaseUncoveredSteeredWakes } = await import("../services/steered-wake-release.js");
const { steeredInputDeliveryRecords } = await import("../services/queued-comment-delivery.js");
const { queuedCommentIdsFromWakePayload } = await import("../lib/queued-comment-context.js");
const { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } = await import("./helpers/embedded-postgres.js");

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("what the steering drain delivers into a live turn", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-steer-delivered-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat run live in its turn; two messages saved while it works, both in the ONE deferred wake the product merges them into; the FIRST has an earlier dispatch's reservation on it. */
  async function seedMessages(input: { separateWakes?: boolean; preCreationFirst?: boolean; reserveFirst?: boolean } = {}) {
    const firstMs = input.preCreationFirst ? -10_000 : 30_000;
    const reserveFirst = input.reserveFirst ?? true;
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const runCreatedAt = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), first = randomUUID(), second = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-200) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId] } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    for (const [id, body, ms] of [[first, "FIRST", firstMs], [second, "SECOND", 40_000]] as const) {
      await db.insert(issueComments).values({ id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body, createdAt: at(ms), updatedAt: at(ms) });
    }
    const wake = async (ids: string[], requestedMs: number, extra: Record<string, unknown> = {}) => {
      const id = randomUUID();
      await db.insert(agentWakeupRequests).values({ id, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(requestedMs),
        idempotencyKey: `conversation-comment:${ids[0]}`,
        payload: { issueId: issue!.id, commentId: ids[0], _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: ids[0], wakeCommentId: ids[0], wakeCommentIds: ids }, ...extra } });
      return id;
    };
    // An earlier dispatch of FIRST reserved it and never settled (a crash between the reservation and the send): a second send of it is refused for as long as the reservation stands.
    const reservation = (queueId: string) => !reserveFirst ? {} : ({ queuedSteeringReservations: { [first]: { queueId, targetRunId: runId, expectedTurnId: "turn-1", messageDigest: "x", commentUpdatedAt: at(firstMs).toISOString() } } });
    const wakeId = randomUUID();
    if (input.separateWakes) {
      const firstWake = randomUUID();
      await db.insert(agentWakeupRequests).values({ id: firstWake, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(firstMs), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(firstWake), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first] } } });
      await wake([second], 40_000);
    } else {
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(firstMs), idempotencyKey: `conversation-comment:${first}`,
        payload: { issueId: issue!.id, commentId: first, ...reservation(wakeId), _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
          wakeReason: "issue_commented", commentId: first, wakeCommentId: first, wakeCommentIds: [first, second] } } });
    }
    return { scope: { companyId, issueId: issue!.id, agentId }, opening: alphaId, first, second, runId };
  }


  /** The provider's own record that it took this message into the live turn (what the runner's acknowledgement event leaves on the run). */
  const providerTook = async (f: { scope: { companyId: string; agentId: string }; runId: string }, messageId: string, seq: number) => {
    await db.insert(heartbeatRunEvents).values({ companyId: f.scope.companyId, runId: f.runId, agentId: f.scope.agentId, seq, eventType: "item.completed",
      sourceEventId: `ack-${messageId}`, payload: { prpEvent: { turnId: "turn-1", itemId: `item:steer:${messageId}`, payload: { kind: "steering_acknowledgement" } } } });
  };
  const drain = async (scope: { companyId: string; issueId: string; agentId: string }, afterOutcome?: () => Promise<void>) => {
    const refused = new Set<string>();
    const outcomes: string[] = [];
    for (let attempt = 0; attempt < 6; attempt++) {
      const outcome = await steerCommittedQueuedComment(db, { ...scope, refused }).then(
        value => value === undefined ? "none" : value === "refused" ? "refused" : "sent", (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
      outcomes.push(outcome);
      await afterOutcome?.();
      if (outcome === "none" || outcome.startsWith("threw")) break;
    }
    return outcomes;
  };
  const wakeRow = (id: string) => db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)).then(rows => rows[0]!);
  const acknowledged = async (runId: string, id: string) => {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return (run!.resultJson as { queuedSteeringAcknowledgements?: Record<string, { status?: string }> } | null)?.queuedSteeringAcknowledgements?.[id]?.status;
  };

  it.each(["single", "merged", "active", "wrong turn", "missing"])("settles only a pending automatic send's own late ACK (%s)", async scenario => {
    const f = await seedMessages({ separateWakes: scenario !== "merged", reserveFirst: false });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId))
      .orderBy(agentWakeupRequests.requestedAt);
    const attempt = { attemptId: randomUUID(), queueId: wake!.id, commentId: f.first, ownerBootId: currentControllerBootId(),
      ownerGeneration: 0, turnId: scenario === "wrong turn" ? "turn-0" : "turn-1", state: "pending", recordedAt: new Date().toISOString() };
    await db.update(heartbeatRuns).set({ resultJson: { automaticSteeringSends: [attempt] } }).where(eq(heartbeatRuns.id, f.runId));
    if (scenario !== "missing") await providerTook(f, f.first, 2);
    // Once the turn ends there is no fresh-send capability. The ACK is still the receiver's proof.
    if (scenario !== "active") await db.insert(heartbeatRunEvents).values({ companyId: f.scope.companyId, runId: f.runId, agentId: f.scope.agentId,
      seq: 4, eventType: "turn.completed", payload: { prpEvent: { turnId: "turn-1" } } });
    await drain(f.scope);
    await drain(f.scope);
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [left] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    const matches = scenario === "single" || scenario === "merged" || scenario === "active";
    expect(await acknowledged(f.runId, f.first)).toBe(matches ? "acknowledged" : undefined);
    const sends = (saved!.resultJson?.automaticSteeringSends ?? []) as Array<typeof attempt>;
    expect(sends[0]).toEqual({ ...attempt, state: matches ? "acknowledged" : "pending" });
    // While the turn is live the second message is sent into it as well: nothing holds it behind the first's unanswered steer.
    // This database holds no provider session, so each of those sends is rejected, and none is ever settled as the first one's.
    const later = sends.slice(1);
    if (scenario === "active") expect(later.length > 0 && later.every(send => send.commentId === f.second && send.state === "rejected")).toBe(true);
    else expect(later).toEqual([]);
    expect(left!.status).toBe(matches && scenario !== "merged" ? "cancelled" : "deferred_issue_execution");
    if (scenario === "merged") expect(queuedCommentIdsFromWakePayload(left!.payload)).toEqual([f.second]);
    expect(await acknowledged(f.runId, f.second)).toBeUndefined();
    if (!matches) return;
    // A successful run can still leave this input unanswered. The entry by itself must not retire the released wake.
    await db.insert(heartbeatRunEvents).values({ companyId: f.scope.companyId, runId: f.runId, agentId: f.scope.agentId,
      seq: 3, sourceEventId: `${f.runId}:input`, eventType: "item.started", payload: { prpEvent: {
        turnId: "turn-1", itemId: `turn-1:input:${f.first}`, payload: { kind: "userMessage" } } } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.first]);
    expect(await steeredInputDeliveryRecords(db, { ...f.scope, commentIds: [f.first] })).toEqual([]);
    expect((await wakeRow(wake!.id)).status).toBe("deferred_issue_execution");
  }, 60_000);

  it.each([["one merged wake", false], ["two wakes", true]])("a message behind one the turn cannot take is still sent into it (%s)", async (_shape, separateWakes) => {
    const f = await seedMessages({ separateWakes });
    await providerTook(f, f.second, 2);
    const outcomes = await drain(f.scope);
    expect(outcomes[0]).toBe("refused");
    expect(outcomes).toContain("sent");
    expect(await acknowledged(f.runId, f.second)).toBe("acknowledged");
    expect(await acknowledged(f.runId, f.first)).toBeUndefined();
  }, 60_000);

  it.each([["one merged wake", false], ["two wakes", true]])("a message saved during the live turn is steered even when an earlier one, saved before the turn existed, waits for its own turn (%s)", async (_shape, separateWakes) => {
    const f = await seedMessages({ separateWakes, preCreationFirst: true, reserveFirst: false });
    await providerTook(f, f.second, 2);
    const outcomes = await drain(f.scope);
    expect(outcomes).toEqual(["sent", "none"]);
    expect(await acknowledged(f.runId, f.second)).toBe("acknowledged");
    // The earlier message is not lost: it is still queued, for its own turn.
    expect(await acknowledged(f.runId, f.first)).toBeUndefined();
    const [left] = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId)).orderBy(agentWakeupRequests.requestedAt);
    expect(left!.status).toBe("deferred_issue_execution");
  }, 60_000);

  // A failure AFTER the provider took the message ends the pass: the message may have been delivered, and the drain must not go on to steer more into a turn whose state it no longer knows.
  // The run ends between the delivery and its receipt: the database ends the run in the same write that records the send (a trigger, in this test database only).
  it("a failure after the message was sent ends the pass (nothing more is sent behind it)", async () => {
    const f = await seedMessages({ separateWakes: true, reserveFirst: false, preCreationFirst: false });
    await providerTook(f, f.first, 2);
    await providerTook(f, f.second, 3);
    await db.execute(sql`create or replace function steer_test_end_run() returns trigger as $$ begin
      if new.status = 'running' and new.result_json ? 'automaticSteeringSends' then new.status := 'failed'; end if; return new; end $$ language plpgsql`);
    await db.execute(sql`create trigger steer_test_end_run before update on heartbeat_runs for each row execute function steer_test_end_run()`);
    try {
      const outcomes = await drain(f.scope, async () => { await db.execute(sql`drop trigger if exists steer_test_end_run on heartbeat_runs`);
        await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.runId)); });
      expect(outcomes).toEqual(["threw:queued_comment_stale_target"]);
      // Neither message got a receipt: the first was delivered but its receipt failed, the second was never tried.
      expect(await acknowledged(f.runId, f.second)).toBeUndefined();
    } finally { await db.execute(sql`drop trigger if exists steer_test_end_run on heartbeat_runs`); }
  }, 60_000);

  it("releases an unanswered steer without fetching the rest of a large run context", async () => {
    const f = await seedMessages({ preCreationFirst: true, reserveFirst: false });
    await providerTook(f, f.second, 2);
    expect(await drain(f.scope)).toEqual(["sent", "none"]);
    const padding = "x".repeat(1024 * 1024);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ conversationSessionGeneration: 0, padding })}::jsonb`,
    }).where(eq(heartbeatRuns.id, f.runId));

    // Observe the JSONB values PostgreSQL actually returns, before the service reads their properties.
    const returned: unknown[] = [];
    const transform = db.$client.options.transform.value;
    const previous = transform.from;
    transform.from = (value, column) => {
      if (column?.type === 3802) returned.push(value);
      return previous ? previous(value, column) : value;
    };
    // The turn broke off before it answered the message it began with, so that one comes back as well.
    try {
      expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.opening, f.second]);
    } finally { transform.from = previous; }
    expect(JSON.stringify(returned).length).toBeLessThan(padding.length);
    expect(returned).toContainEqual({ issueId: f.scope.issueId, conversationSessionGeneration: 0 });
  }, 60_000);

  // The message steered out of a merged wake leaves its older neighbour in it. If the turn is cut before a reply, the steered message goes back into that wake, in order, for the next run.
  it("a merged wake's steered message goes back into the wake when the turn is cut before a reply", async () => {
    const f = await seedMessages({ preCreationFirst: true, reserveFirst: false });
    await providerTook(f, f.second, 2);
    expect(await drain(f.scope)).toEqual(["sent", "none"]);
    const wakeIds = async () => {
      const [wake] = await db.select({ payload: agentWakeupRequests.payload, status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId));
      return { ids: queuedCommentIdsFromWakePayload(wake!.payload), status: wake!.status };
    };
    expect(await wakeIds()).toEqual({ ids: [f.first], status: "deferred_issue_execution" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.second]);
    expect(await wakeIds()).toEqual({ ids: [f.first, f.second], status: "deferred_issue_execution" });
    // Once only.
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([]);
  }, 60_000);

  // The person discards the older message that was left in the wake: the message is deleted and the now-empty wake is cancelled, keeping its saved ids. The turn then fails before replying to the
  // steered one: its owed turn must come back exactly once, and the deleted message must not.
  it("a steered message comes back into a wake the person emptied by discarding the older message", async () => {
    const f = await seedMessages({ reserveFirst: true });
    await providerTook(f, f.second, 2);
    expect((await drain(f.scope))[0]).toBe("refused");
    expect(await acknowledged(f.runId, f.second)).toBe("acknowledged");
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId));
    expect(queuedCommentIdsFromWakePayload(wake!.payload)).toEqual([f.first]);
    // Discard of the older message: the comment is deleted and the empty wake cancelled with its payload kept.
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.first));
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, wake!.id));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.second]);
    const after = async () => {
      const [row] = await db.select({ payload: agentWakeupRequests.payload, status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
      return { ids: queuedCommentIdsFromWakePayload(row!.payload), status: row!.status };
    };
    expect(await after()).toEqual({ ids: [f.second], status: "deferred_issue_execution" });
    // A second end of the same run owes nothing more.
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([]);
    expect(await after()).toEqual({ ids: [f.second], status: "deferred_issue_execution" });
  }, 60_000);

  // A waiting wake that still names a message the person has since deleted: the release puts the steered message back and leaves the deleted one out.
  it("a steered message comes back into a waiting wake without the older message the person deleted", async () => {
    const f = await seedMessages({ reserveFirst: true });
    await providerTook(f, f.second, 2);
    expect((await drain(f.scope))[0]).toBe("refused");
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.scope.companyId));
    expect(queuedCommentIdsFromWakePayload(wake!.payload)).toEqual([f.first]);
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.first));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.scope.companyId, runId: f.runId })).toEqual([f.second]);
    const [row] = await db.select({ payload: agentWakeupRequests.payload, status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect({ ids: queuedCommentIdsFromWakePayload(row!.payload), status: row!.status }).toEqual({ ids: [f.second], status: "deferred_issue_execution" });
  }, 60_000);

  // Saved between the message that opened the run and the run itself: a picture the turn can take is treated as a text there is.
  it.each([["joins first", 3, false, "first"], ["waits when it is too large, and holds nobody", 10 * 1024 * 1024 + 1, false, "second"],
    ["holds what is behind it when it was changed, as a text does", 3, true, null]] as const)("a picture from before the run %s", async (_what, byteSize, changed, head) => {
    const f = await seedMessages({ preCreationFirst: true, reserveFirst: false, separateWakes: true });
    const { companyId, issueId, agentId } = f.scope;
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const opening = String(run!.contextSnapshot!.wakeCommentId), saved = new Date(run!.createdAt.getTime() - 20_000);
    await db.update(issueComments).set({ createdAt: saved, updatedAt: saved }).where(eq(issueComments.id, opening));
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "claimed", runId: f.runId,
      requestedByActorType: "user", requestedByActorId: "local-board", requestedAt: saved, idempotencyKey: `conversation-comment:${opening}`, payload: { issueId, commentId: opening } });
    const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: f.first, originalFilename: "total.png", contentType: "image/png",
      byteSize, sha256: "0".repeat(64) }).returning();
    await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id, issueCommentId: f.first });
    if (changed) await db.update(issueComments).set({ updatedAt: new Date() }).where(eq(issueComments.id, f.first));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect((await findAutomaticSteeringHead(db, issue!, run!, false))?.commentId ?? null).toBe(head && f[head]);
  }, 60_000);

  // The board says what the head search does: a message saved before the run was created is held for its own run (shown as held, so nothing offers to steer it automatically), and one saved after it is not.
  it("the board marks a message saved before the run was created as held for its own run, and the later one as not held", async () => {
    const f = await seedMessages({ preCreationFirst: true, reserveFirst: false });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.scope.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const queue = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run! as never, actor: { actorType: "user", actorId: "local-board" } as never });
    expect(queue.entries.map(entry => [entry.comment.id, entry.automaticHold ?? null])).toEqual([[f.first, "next_run"], [f.second, null]]);
  }, 60_000);
});
