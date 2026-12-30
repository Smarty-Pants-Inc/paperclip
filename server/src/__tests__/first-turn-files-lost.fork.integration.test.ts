import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createWakeQueue, handOverWaitingStarts, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message joined the first turn of a task's run, and that turn was lost. Its words are in the next run's history, its files aren't:
// a message with a file comes again, once, whether the retry is made before the lost run is closed or after it.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a message with a file in a first turn that was lost (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("first-turn-files-"); db = createDb(temporary.connectionString); }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const resolveSessionBeforeForWakeup: WakeQueueDeps["resolveSessionBeforeForWakeup"] = async ({ agentId, taskKey }) => {
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    return agent && taskKey ? createHeartbeatRunState(db).resolveSessionBeforeForWakeup(agent, taskKey) : null;
  };
  const release = (input: { companyId: string; runId: string }) => createWakeQueue(db, {
    resolveResponsibleUserId: async () => "sam", getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup,
    wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
      mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  } as never).releaseIssueExecution({ ...input, now: new Date(), suppressImmediateRecovery: true });

  async function lost(input: { file?: boolean; running?: boolean; stopped?: boolean; answered?: boolean; steered?: boolean; sealed?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), taskId = randomUUID(), openingId = randomUUID(), messageId = randomUUID();
    const at = (seconds: number) => new Date(Date.now() - 600_000 + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Relay", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await db.insert(issues).values({ id: taskId, companyId, title: "Check March", status: "in_progress", workMode: "standard", assigneeAgentId: agentId });
    await db.insert(issueComments).values([openingId, messageId].map((id, i) => ({ id, companyId, issueId: taskId, authorType: "user" as const, authorUserId: "sam",
      body: i ? "What is wrong here?" : "Check March.", createdAt: at(i * 30), updatedAt: at(i * 30) })));
    if (input.file !== false) {
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: messageId, originalFilename: "total.png", contentType: "image/png", byteSize: 3, sha256: "0".repeat(64) }).returning();
      await db.insert(issueAttachments).values({ companyId, issueId: taskId, assetId: asset!.id, issueCommentId: messageId });
    }
    const run = async (created: number, more: Partial<typeof heartbeatRuns.$inferInsert> = {}) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: taskId, responsibleUserId: "sam", invocationSource: "on_demand",
        createdAt: at(created), startedAt: at(created), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "codex" }, task: { workMode: "standard" } } },
        contextSnapshot: { issueId: taskId, taskId, wakeCommentId: openingId, wakeCommentIds: [openingId] }, resultJson: {}, ...more });
      await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId: taskId, phase: "executing" });
      await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, taskId));
      return id;
    };
    const event = (runId: string, seq: number, eventType: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType,
      sourceEventId: `${runId}:${seq}`, payload: { prpEvent: { turnId: `turn-of-${runId}` } } });
    const ends = async (runId: string, status: "failed" | "succeeded", result: Record<string, unknown> = {}) => {
      await db.update(heartbeatRuns).set({ status, finishedAt: new Date(), resultJson: result }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, runId));
    };
    const first = await run(0);
    if (input.steered) await event(first, 1, "turn.started");
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: "sam", requestedAt: at(30), payload: { issueId: taskId, commentId: messageId, _paperclipWakeContext: { issueId: taskId, taskId,
        source: "issue.comment", wakeReason: "issue_commented", commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } }).returning();
    const claim = (runId: string) => claimFirstTurnQueuedInput(db, { companyId, runId, issueId: taskId, agentId });
    if (!input.steered) {
      const text = await claim(first);
      expect(text).toContain("What is wrong here?");
      if (input.file !== false) expect(text).toContain("artifactId:");
      if (!input.sealed) await event(first, 1, "turn.started");
    }
    if (input.answered) await event(first, 2, "turn.completed");
    if (!input.running) await ends(first, "failed", input.stopped ? { personStop: { requestedAt: new Date().toISOString(), userId: "sam" } } : {});
    return { companyId, taskId, agentId, messageId, openingId, wakeId: wake!.id, first, run, claim, event, ends, close: (runId: string) => release({ companyId, runId }),
      delivered: async () => (await deliveredQueuedCommentIds(db, { companyId, issueId: taskId, agentId, commentIds: [messageId] })).has(messageId),
      /** The runs that the message opened, and the requests that still hold it. */
      async owners() {
        const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(sql`${heartbeatRuns.companyId} = ${companyId} and ${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${messageId}`);
        const waiting = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(sql`${agentWakeupRequests.companyId} = ${companyId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
        return { runs: runs.length, waiting: waiting.length };
      } };
  }

  it("does not retire an uncopied picture when the only final names a different message", async () => {
    const f = await lost({ running: true });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.first, agentId: f.agentId, seq: 2, eventType: "item.completed",
      sourceEventId: randomUUID(), payload: { prpEvent: { turnId: `turn-of-${f.first}`, itemId: "other:final",
        payload: { kind: "agentMessage", channel: "final", text: "March checked.", answers: [f.openingId] } } } });
    await f.event(f.first, 3, "turn.completed");
    await f.ends(f.first, "succeeded");
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
  });

  it("does not silently retire an uncopied picture when the first turn ends without a final", async () => {
    const f = await lost({ answered: true });
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId));
    expect(comments.filter(row => row.authorType === "system" && row.body.includes("send the files again"))).toHaveLength(1);
  });

  it.each(["failed", "stopped", "answered"])("warns once only for an uncertain first-turn copy: %s", async outcome => {
    const f = await lost({ running: true });
    const [asset] = await db.select().from(assets).where(eq(assets.companyId, f.companyId));
    await db.insert(activityLog).values({ companyId: f.companyId, actorType: "agent", actorId: f.agentId, runId: f.first,
      action: "runner.artifact_install", entityType: "issue", entityId: f.taskId, details: { artifactId: asset!.id,
        destination: `message-file-${asset!.id}.png`, byteSize: asset!.byteSize, sha256: asset!.sha256, outcome: "completed" } });
    if (outcome === "answered") {
      // The driver lists steers in answers, not the opening itself.
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.first, agentId: f.agentId, seq: 2, eventType: "item.completed",
        sourceEventId: randomUUID(), payload: { prpEvent: { turnId: `turn-of-${f.first}`, itemId: "answer:final",
          payload: { kind: "agentMessage", channel: "final", text: "The total is off by one.", answers: [] } } } });
      await f.event(f.first, 3, "turn.completed");
    }
    await f.ends(f.first, outcome === "answered" ? "succeeded" : "failed", outcome === "stopped" ? { personStop: { requestedAt: new Date().toISOString(), userId: "sam" } } : {});
    await Promise.all([f.close(f.first), f.close(f.first)]);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId));
    expect(comments.filter(row => row.authorType === "system" && row.body.includes("send the files again"))).toHaveLength(outcome === "answered" ? 0 : 1);
  });

  it("does not lose the picture to a retry that only received the words in history", async () => {
    const f = await lost();
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, f.messageId));
    const retry = await f.run(300, { retryOfRunId: f.first, runnerProfileJson: { nativeDeliveredContinuationMessages: { [f.messageId]: comment!.updatedAt.toISOString() },
      nativeExecutionInput: { provider: { kind: "codex" }, task: { workMode: "standard" } } }, contextSnapshot: { issueId: f.taskId,
      wakeCommentId: f.openingId, wakeCommentIds: [f.openingId], executionContinuation: { messages: [{ id: f.messageId, body: "What is wrong here?" }] } } });
    expect(await f.claim(retry)).toContain("artifactId:");
    await f.event(retry, 1, "turn.started");
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    expect(await f.delivered()).toBe(true);
    await f.event(retry, 2, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
  });

  it("gives a retry the picture that joined the lost turn while it worked", async () => {
    const f = await lost({ running: true, steered: true });
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, f.wakeId));
    await f.ends(f.first, "failed", { queuedSteeringAcknowledgements: { [f.messageId]: {
      status: "acknowledged", queueId: f.wakeId, turnId: `turn-of-${f.first}`, afterEventSeq: 1, acknowledgedAt: new Date().toISOString() } } });
    const retry = await f.run(300, { retryOfRunId: f.first, runnerProfileJson: { nativeExecutionInput: { provider: { kind: "codex" }, task: { workMode: "standard" } } },
      contextSnapshot: { issueId: f.taskId, wakeCommentId: f.openingId, wakeCommentIds: [f.openingId], executionContinuation: { messages: [{ id: f.messageId, body: "What is wrong here?" }] } } });
    expect(await f.claim(retry)).toContain("artifactId:");
  });

  it("does not silently strip the picture on a second claim when the file tool is no longer available", async () => {
    const f = await lost({ running: true, sealed: true });
    expect(await f.claim(f.first)).toContain("download_artifact");
    await db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, f.taskId));
    const repeat = await f.claim(f.first);
    expect(repeat).not.toContain("download_artifact");
    expect(repeat).toContain("file");
  });

  it.each(["named", "left out", "earlier unknown", "later unrelated turn"])("checks the actual final for a steered picture: %s", async which => {
    const f = await lost({ running: true, steered: true });
    const turnId = `turn-of-${f.first}`;
    const now = new Date();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    const item = (seq: number, id: string, payload: Record<string, unknown>, turn = turnId) => db.insert(heartbeatRunEvents).values({
      companyId: f.companyId, agentId: f.agentId, runId: f.first, seq, sourceEventId: randomUUID(), eventType: "item.completed",
      payload: { prpEvent: { turnId: turn, itemId: `${turn}:${id}`, payload } } });
    await item(2, `steer:${f.messageId}`, { kind: "steering_acknowledgement" });
    if (which === "earlier unknown") await item(3, "note", { kind: "agentMessage", channel: "unknown", text: "Checking." });
    await item(4, "final", { kind: "agentMessage", channel: "final", text: "Done.", answers: [which === "named" ? f.messageId : f.openingId] });
    await f.event(f.first, 5, "turn.completed");
    if (which === "later unrelated turn") {
      await item(6, "final", { kind: "agentMessage", channel: "final", text: "Recovery complete." }, "recovery");
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.first, seq: 7,
        eventType: "turn.completed", sourceEventId: randomUUID(), payload: { prpEvent: { turnId: "recovery" } } });
    }
    await f.ends(f.first, "succeeded", { queuedSteeringAcknowledgements: { [f.messageId]: {
      status: "acknowledged", queueId: f.wakeId, turnId, afterEventSeq: 2, acknowledgedAt: now.toISOString() } } });
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: which === "named" ? 0 : 1, waiting: 0 });
  });

  // At the hand-over a message the turn has begun with counts as taken; one it had only sealed goes along at once.
  it.each(["after", "before"])("goes once to the agent who got the task %s the turn had begun with it", async when => {
    const f = await lost({ running: true, sealed: when === "before" });
    const [next] = await db.insert(agents).values({ companyId: f.companyId, name: "Next", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    await db.transaction(async tx => {
      await handOverWaitingStarts(tx as never, { companyId: f.companyId, issueId: f.taskId, fromAgentId: f.agentId, toAgentId: next!.id });
      // As services/issues.ts does next: what was not handed over ends.
      await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.agentId, f.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await tx.update(issues).set({ assigneeAgentId: next!.id, executionRunId: null }).where(eq(issues.id, f.taskId));
    });
    await f.ends(f.first, "failed");
    await f.close(f.first);
    await f.close(f.first);
    const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(waiting.map(wake => [wake.agentId, queuedCommentIdsFromWakePayload(wake.payload)])).toEqual([[next!.id, [f.messageId]]]);
  });

  it("counts as taken while its run works", async () => {
    const f = await lost({ running: true });
    expect(await f.delivered()).toBe(true);
  });

  it("opens one run of its own when no retry is made before the lost run is closed", async () => {
    const f = await lost();
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
  });

  it("joins the retry that was made before the lost run is closed, and gets no run of its own", async () => {
    const f = await lost(), retry = await f.run(300, { retryOfRunId: f.first });
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    expect(await f.claim(retry)).toContain("artifactId:");
    await f.event(retry, 1, "turn.started");
    await f.event(retry, 2, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
  });

  it("is brought once when the retry's first turn begins before the lost run is closed", async () => {
    const f = await lost(), retry = await f.run(300, { retryOfRunId: f.first });
    const joined = (await f.claim(retry))?.includes("artifactId:") ?? false;
    await f.event(retry, 1, "turn.started");
    await f.close(f.first);
    await f.event(retry, 2, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: joined ? 0 : 1, waiting: 0 });
  });

  it.each([["after a person's Stop", { stopped: true }], ["without a file", { file: false }], ["when its turn ended", { answered: true }]] as const)(
    "starts nothing by itself, as before: %s", async (_when, input) => {
      const f = await lost(input);
      await f.close(f.first);
      expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    });
});
