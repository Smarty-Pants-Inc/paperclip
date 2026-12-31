import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, assets, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createWakeQueue, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { releaseUncoveredSteeredWakes } from "../services/steered-wake-release.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { claimFirstTurnQueuedInput, type FirstTurnQueuedInputReceipt } from "../services/native-runtime/first-turn-queued-input.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { KEPT_FOR_NEXT_HOLDER, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// An older server could take a picture into a task's first turn or steer it into the running turn.
// A new server can still find either receipt when it closes the run, even though it won't issue one now.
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

  async function lost(input: { owner?: string; beside?: "text" | "picture"; file?: boolean; running?: boolean; stopped?: boolean;
    answered?: boolean; steered?: boolean; sealed?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), taskId = randomUUID(), openingId = randomUUID(), messageId = randomUUID();
    const at = (seconds: number) => new Date(Date.now() - 600_000 + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Relay", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await db.insert(issues).values({ id: taskId, companyId, title: "Check March", status: "in_progress", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: input.owner });
    const messageIds = [messageId];
    const attach = async (id: string, name: string) => {
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: id, originalFilename: name, contentType: "image/png", byteSize: 3, sha256: "0".repeat(64) }).returning();
      await db.insert(issueAttachments).values({ companyId, issueId: taskId, assetId: asset!.id, issueCommentId: id });
    };
    await db.insert(issueComments).values([openingId, messageId].map((id, i) => ({ id, companyId, issueId: taskId, authorType: "user" as const,
      authorUserId: i ? "sam" : input.owner ?? "sam", body: i ? "What is wrong here?" : "Check March.", createdAt: at(i * 30), updatedAt: at(i * 30) })));
    if (input.file !== false) await attach(messageId, "total.png");
    if (input.beside) {
      const id = randomUUID();
      await db.insert(issueComments).values({ id, companyId, issueId: taskId, authorType: "user", authorUserId: "sam",
        body: "Compare with February.", createdAt: at(15), updatedAt: at(15) });
      messageIds.unshift(id);
      if (input.beside === "picture") await attach(id, "february.png");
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
        source: "issue.comment", wakeReason: "issue_commented", commentId: messageId, wakeCommentId: messageId, wakeCommentIds: messageIds } } }).returning();
    const claim = (runId: string) => claimFirstTurnQueuedInput(db, { companyId, runId, issueId: taskId, agentId });
    // The seal kept the original deferred wake intact. Only the run that wrote it can own it.
    const oldSeal = async (runId: string) => {
      const firstTurnQueuedInput: FirstTurnQueuedInputReceipt = { schema: "paperclip.first-turn-queued-input.v1", runId,
        wakeupRequestIds: [wake!.id], commentIds: messageIds, wholeCommentIds: messageIds, claimedAt: new Date().toISOString() };
      await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ firstTurnQueuedInput })}::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
    };
    if (!input.steered) {
      if (input.file === false) expect(await claim(first)).toContain("What is wrong here?");
      else await oldSeal(first);
      if (!input.sealed) await event(first, 1, "turn.started");
    }
    if (input.answered) await event(first, 2, "turn.completed");
    if (!input.running) await ends(first, "failed", input.stopped ? { personStop: { requestedAt: new Date().toISOString(), userId: "sam" } } : {});
    return { companyId, taskId, agentId, messageId, messageIds, openingId, wakeId: wake!.id, first, run, claim, oldSeal, event, ends, close: (runId: string) => release({ companyId, runId }),
      delivered: async () => (await deliveredQueuedCommentIds(db, { companyId, issueId: taskId, agentId, commentIds: [messageId] })).has(messageId),
      /** The runs that the message opened, and the requests that still hold it. */
      async owners() {
        const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(sql`${heartbeatRuns.companyId} = ${companyId} and ${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${messageId}`);
        const waiting = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(sql`${agentWakeupRequests.companyId} = ${companyId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
        return { runs: runs.length, waiting: waiting.length };
      } };
  }

  async function releaseWithReads(f: Awaited<ReturnType<typeof lost>>) {
    const { captureTransactionQueries } = await import("./helpers/query-plan.js");
    return captureTransactionQueries(db, tx => releaseUncoveredSteeredWakes(tx, { companyId: f.companyId, runId: f.first }));
  }

  it.each(["older", "tied", "missing", "null"])("only a matching acknowledgement at or after the lost run takes the file: %s", async which => {
    const f = await lost();
    await f.run(which === "older" ? -1 : 0, { resultJson: which === "null" ? null : which === "missing" ? {} : {
      queuedSteeringAcknowledgements: { [f.messageId]: { status: "acknowledged" } },
    } });
    expect((await releaseWithReads(f)).result).toEqual(which === "tied" ? [] : [f.messageId]);
  });

  it("ignores malformed, noncanonical, foreign and deleted file references on a stopped turn", async () => {
    const f = await lost({ running: true, steered: true });
    const foreign = await lost(), deleted = await lost();
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, deleted.messageId));
    const ids = ["not-an-id", f.messageId.toUpperCase(), f.messageId.replaceAll("-", ""), foreign.messageId, deleted.messageId, f.messageId];
    const now = new Date().toISOString();
    await f.ends(f.first, "failed", { personStop: { requestedAt: now }, queuedSteeringAcknowledgements: Object.fromEntries(
      ids.map(id => [id, { status: "acknowledged", queueId: f.wakeId, acknowledgedAt: now }])) });
    const { queries } = await releaseWithReads(f);
    const matches = [];
    for (const read of queries.filter(q => q.query.includes("issue_attachments file"))) {
      const rows = await db.$client.unsafe(read.query, read.params as never[]);
      if (rows.length) matches.push(read.params.find(value => ids.includes(String(value))));
    }
    expect(matches).toEqual([f.messageId]);
  });

  it("looks up the file by message without walking other tasks or the agent's later history", async () => {
    const f = await lost();
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.execute(sql`insert into issues (company_id, title) select ${f.companyId}, 'Other ' || n from generate_series(1, 2048) n`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, native_issue_id, status)
      select company_id, ${f.agentId}, id, 'succeeded' from issues where company_id = ${f.companyId} and id <> ${f.taskId}`);
    await db.execute(sql`with messages as (
        insert into issue_comments (company_id, issue_id, body) select company_id, id, 'Other' from issues
        where company_id = ${f.companyId} and id <> ${f.taskId} returning *
      ), files as (
        insert into assets (company_id, provider, object_key, content_type, byte_size, sha256)
        select company_id, 'local_disk', id::text, 'image/png', 3, repeat('0', 64) from messages returning *
      ) insert into issue_attachments (company_id, issue_id, issue_comment_id, asset_id)
        select m.company_id, m.issue_id, m.id, a.id from messages m join files a on a.object_key = m.id::text`);
    await db.execute(sql`analyze issue_comments, issue_attachments, heartbeat_runs`);
    const { explainGenericPlanTree, flattenRawPlan } = await import("./helpers/query-plan.js");
    const { result, queries } = await releaseWithReads(f);
    expect(result).toEqual([f.messageId]);
    const read = queries.find(q => q.query.includes("issue_attachments file"))!;
    expect(read).toBeDefined();
    const planDb = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      const [row] = await planDb.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
      const custom = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
      for (const plan of [custom, await explainGenericPlanTree(planDb, read)]) {
        const scans = flattenRawPlan(plan).filter(n => ["issue_comments", "issue_attachments", "heartbeat_runs"].includes(String(n["Relation Name"])));
        const visited = scans.reduce((sum, n) => sum + Number(n["Actual Loops"]) * (Number(n["Actual Rows"]) + Number(n["Rows Removed by Filter"] ?? 0)), 0);
        expect(visited).toBeGreaterThan(0);
        expect.soft(visited).toBeLessThan(100);
      }
    } finally { await planDb.$client.end(); }
  });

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

  async function installed(f: Awaited<ReturnType<typeof lost>>) {
    const [asset] = await db.select().from(assets).where(eq(assets.companyId, f.companyId));
    await db.insert(activityLog).values({ companyId: f.companyId, actorType: "agent", actorId: f.agentId, runId: f.first,
      action: "runner.artifact_install", entityType: "issue", entityId: f.taskId, details: { artifactId: asset!.id,
        destination: `message-file-${asset!.id}.png`, byteSize: asset!.byteSize, sha256: asset!.sha256, outcome: "completed" } });
  }

  it.each(["failed", "stopped", "answered"])("warns once only for an uncertain first-turn copy: %s", async outcome => {
    const f = await lost({ running: true });
    await installed(f);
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

  async function retryWithHistory(f: Awaited<ReturnType<typeof lost>>) {
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, f.messageId));
    return f.run(300, { retryOfRunId: f.first, runnerProfileJson: { nativeDeliveredContinuationMessages: { [f.messageId]: comment!.updatedAt.toISOString() },
      nativeExecutionInput: { provider: { kind: "codex" }, task: { workMode: "standard" } } }, contextSnapshot: { issueId: f.taskId,
      wakeCommentId: f.openingId, wakeCommentIds: [f.openingId], executionContinuation: { messages: [{ id: f.messageId, body: "What is wrong here?" }] } } });
  }

  it("returns the picture when a retry starts with only the words in history and fails", async () => {
    const f = await lost(), retry = await retryWithHistory(f);
    expect(await f.delivered()).toBe(true);
    expect(await f.claim(retry)).toBeNull();
    await f.event(retry, 1, "turn.started");
    // The claim must have settled the old receipt already, without a second close to rescue it.
    expect(await f.delivered()).toBe(false);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    await f.close(f.first);
    await f.ends(retry, "failed");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
  });

  async function lostSteer(outcome: "installed" | "stopped" | "unread") {
    const f = await lost({ running: true, steered: true });
    const now = new Date();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    if (outcome === "installed") await installed(f);
    await f.ends(f.first, "failed", { queuedSteeringAcknowledgements: { [f.messageId]: {
      status: "acknowledged", queueId: f.wakeId, turnId: `turn-of-${f.first}`, afterEventSeq: 1, acknowledgedAt: now.toISOString() } },
      ...(outcome === "stopped" ? { personStop: { requestedAt: now.toISOString(), userId: "sam" } } : {}) });
    return f;
  }

  // A lost runner leaves the same install record whether or not it got as far as opening the copy.
  it.each(["installed", "stopped"] as const)("does not repeat an old task steer: %s", async outcome => {
    const f = await lostSteer(outcome);
    await f.close(f.first);
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId));
    expect(comments.filter(row => row.authorType === "system" && row.body.includes(`#comment-${f.messageId}`)))
      .toHaveLength(outcome === "installed" ? 1 : 0);
  });

  it("restores the cancelled wake when a retry finds an old steer of a picture", async () => {
    const f = await lostSteer("unread"), retry = await retryWithHistory(f);
    expect(await f.claim(retry)).toBeNull();
    const [returned] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(returned).toMatchObject({ status: "deferred_issue_execution", payload: { steeredWakeReleasedFromRun: f.first } });
    expect(queuedCommentIdsFromWakePayload(returned!.payload)).toEqual([f.messageId]);
  });

  it("does not silently strip the picture on replay of an old task seal, even before a switch to planning", async () => {
    const f = await lost({ running: true, sealed: true });
    for (const workMode of ["standard", "planning"]) {
      await db.update(issues).set({ workMode }).where(eq(issues.id, f.taskId));
      const repeat = await f.claim(f.first);
      expect(repeat).toContain("What is wrong here?");
      expect(repeat).not.toContain("download_artifact");
      expect(repeat).toContain("files that are no longer available to this turn");
    }
  });

  it.each(["named", "left out", "no steers read", "earlier unknown", "later unrelated turn"])("checks the actual final for a steered picture: %s", async which => {
    const f = await lost({ running: true, steered: true });
    const turnId = `turn-of-${f.first}`;
    const now = new Date();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    const item = (seq: number, id: string, payload: Record<string, unknown>, turn = turnId) => db.insert(heartbeatRunEvents).values({
      companyId: f.companyId, agentId: f.agentId, runId: f.first, seq, sourceEventId: randomUUID(), eventType: "item.completed",
      payload: { prpEvent: { turnId: turn, itemId: `${turn}:${id}`, payload } } });
    await item(2, `steer:${f.messageId}`, { kind: "steering_acknowledgement" });
    if (which === "earlier unknown") await item(3, "note", { kind: "agentMessage", channel: "unknown", text: "Checking." });
    const answers = which === "no steers read" ? [] : [which === "named" ? f.messageId : f.openingId];
    await item(4, "final", { kind: "agentMessage", channel: "final", text: "Done.", answers });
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
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId));
    expect(comments.filter(row => row.authorType === "system" && row.body.includes(`#comment-${f.messageId}`)))
      .toHaveLength(which === "named" ? 1 : 0);
  });

  async function handover(f: Awaited<ReturnType<typeof lost>>) {
    const { companyId, taskId: issueId } = f;
    const [next] = await db.insert(agents).values({ companyId, name: "Next", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const move = (toAgentId: string | null) => db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      // This version cancels the former holder's requests at reassignment (services/issues.ts).
      await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.agentId, f.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await tx.update(issues).set({ assigneeAgentId: toAgentId, executionRunId: null }).where(eq(issues.id, issueId));
    });
    const waiting = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wake => [wake.agentId, wake.requestedByActorId, queuedCommentIdsFromWakePayload(wake.payload)]);
    const close = () => releaseUncoveredSteeredWakes(db, { companyId, runId: f.first });
    return { next: next!.id, move, waiting, close };
  }

  // The lost run returns the picture whether its first turn began or was only sealed.
  it.each(["after", "before"])("goes once to the agent who got the task %s the turn had begun with it", async when => {
    const f = await lost({ running: true, sealed: when === "before" });
    const h = await handover(f);
    await h.move(h.next);
    await f.ends(f.first, "failed");
    await f.close(f.first);
    await f.close(f.first);
    expect(await h.waiting()).toEqual([[h.next, "sam", [f.messageId]]]);
  });

  it.each(["first turn", "steered"])("hands on both uncopied pictures from one request once: %s", async mode => {
    const steered = mode === "steered";
    const f = await lost({ running: true, beside: "picture", steered });
    const h = await handover(f);
    const now = new Date();
    if (steered) await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    await h.move(h.next);
    expect(await h.waiting()).toEqual([]);
    await f.ends(f.first, "failed", steered ? { queuedSteeringAcknowledgements: Object.fromEntries(f.messageIds.map(id => [id, {
      status: "acknowledged", queueId: f.wakeId, turnId: `turn-of-${f.first}`, afterEventSeq: 1, acknowledgedAt: now.toISOString() }])) } : {});
    expect((await h.close()).sort()).toEqual([...f.messageIds].sort());
    expect(await h.waiting()).toEqual([[h.next, "sam", f.messageIds]]);
    expect(await h.close()).toEqual([]);
    expect(await h.waiting()).toEqual([[h.next, "sam", f.messageIds]]);
  });

  it("finishes a committed return on the next close without releasing it twice", async () => {
    const f = await lost({ running: true });
    const h = await handover(f);
    await h.move(null);
    await f.ends(f.first, "failed");
    expect(await h.close()).toEqual([f.messageId]);
    const [kept] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(kept?.error).toBe(KEPT_FOR_NEXT_HOLDER);
    // Recreate the gap: the task has a holder, the return committed, but the transfer never ran.
    await db.update(issues).set({ assigneeAgentId: h.next }).where(eq(issues.id, f.taskId));
    expect(await h.close()).toEqual([]);
    expect(await h.waiting()).toEqual([[h.next, "sam", [f.messageId]]]);
    expect(await h.close()).toEqual([]);
    expect(await h.waiting()).toEqual([[h.next, "sam", [f.messageId]]]);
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

  it("gets no extra run if the retry already sealed it on the old server", async () => {
    const f = await lost(), retry = await retryWithHistory(f);
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    await f.oldSeal(retry);
    await f.event(retry, 1, "turn.started");
    expect(await f.delivered()).toBe(true);
    await f.event(retry, 2, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
  });

  it("gets its own run once when a new retry begins before the lost run is closed", async () => {
    const f = await lost(), retry = await f.run(300, { retryOfRunId: f.first });
    expect(await f.claim(retry)).toBeNull();
    await f.event(retry, 1, "turn.started");
    await f.close(f.first);
    await f.event(retry, 2, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
  });

  it.each([["after a person's Stop", { stopped: true }], ["without a file", { file: false }], ["when its turn ended", { answered: true }]] as const)(
    "starts nothing by itself, as before: %s", async (_when, input) => {
      const f = await lost(input);
      await f.close(f.first);
      expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    });
});
