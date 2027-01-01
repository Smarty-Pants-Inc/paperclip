import { spawn } from "node:child_process";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, approvals, assets, authUsers, companies, companyMemberships, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createWakeQueue, handOverWaitingStarts, KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS, readBoardQueuedComments, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { toEnvironmentLease } from "../services/environments.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { readNativeMonitorDelivery, readNativeMonitorSource } from "../services/native-runtime/native-monitor-delivery.js";
import { buildPaperclipWakePayload, createHeartbeatRunPreparation, mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { errorHandler } from "../middleware/index.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueApprovalService } from "../services/issue-approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { issueService } from "../services/issues.js";
import { claimFirstTurnQueuedInput, type FirstTurnQueuedInputReceipt } from "../services/native-runtime/first-turn-queued-input.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { ensureSteeredWakeRelease, pendingSteeredWakeReleases } from "../services/pending-steered-wake-release.js";
import { releaseUncoveredSteeredWakes } from "../services/steered-wake-release.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A picture on a task goes into the first turn or joins the running one. When the run is closed, a picture that nobody
// copied gets its request back, and a hand-back that fails is tried again before anything else begins on the task.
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
  const release = (input: { companyId: string; runId: string }, connection = db) => createWakeQueue(connection, {
    resolveResponsibleUserId: async () => "sam", getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup,
    wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
      mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  } as never).releaseIssueExecution({ ...input, now: new Date(), suppressImmediateRecovery: true });

  async function lost(input: { owner?: string; beside?: "text" | "picture"; file?: boolean; running?: boolean; stopped?: boolean;
    answered?: boolean; steered?: boolean; sealed?: boolean; tooLarge?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), taskId = randomUUID(), openingId = randomUUID(), messageId = randomUUID();
    const at = (seconds: number) => new Date(Date.now() - 600_000 + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Relay", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await db.insert(issues).values({ id: taskId, companyId, title: "Check March", status: "in_progress", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: input.owner });
    const messageIds = [messageId];
    const attach = async (id: string, name: string) => {
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: id, originalFilename: name, contentType: "image/png", byteSize: input.tooLarge ? 10 * 1024 * 1024 + 1 : 3, sha256: "0".repeat(64) }).returning();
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
    const { releaseUncoveredSteeredWakes } = await import("../services/steered-wake-release.js");
    const { captureTransactionQueries } = await import("./helpers/query-plan.js");
    return captureTransactionQueries(db, tx => releaseUncoveredSteeredWakes(tx, { companyId: f.companyId, runId: f.first }));
  }

  async function pictureAndTexts() {
    const f = await lost({ owner: "sam", beside: "text", running: true, steered: true, tooLarge: true });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    const before = f.messageIds[0]!, later = randomUUID(), last = randomUUID(), other = randomUUID();
    const ids = [...f.messageIds, later, last, other];
    for (const [i, id] of [later, last, other].entries()) {
      const at = new Date(+wake!.requestedAt + 200 * (i + 1));
      await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.taskId, authorType: "user",
        authorUserId: id === other ? "pat" : "sam", body: `And text ${i + 1}.`, createdAt: at, updatedAt: at });
    }
    const save = (order: string[]) => db.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake!.payload, order) })
      .where(eq(agentWakeupRequests.id, f.wakeId));
    await save(ids);
    const snapshot = async (runId = f.first, steeringDisposition: "available" | "temporarily_unavailable" = "available") => {
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.taskId));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run!, steeringDisposition,
        actor: { actorType: "user", actorId: "sam", agentId: null, runId: null, agentApiKeyId: null } });
      const head = (skip: string[] = []) => findAutomaticSteeringHead(db, issue!, run!, false, "automatic", new Set(skip));
      return { board, head };
    };
    return { ...f, before, later, last, other, save, snapshot };
  }

  it("keeps only the picture sender's later texts out of the working turn and its countdown", async () => {
    const f = await pictureAndTexts();
    const { board, head } = await f.snapshot();
    expect(await head()).toMatchObject({ commentId: f.before });
    expect(await head([f.before])).toMatchObject({ commentId: f.other });
    expect(await head([f.before, f.other])).toBeNull();
    expect(board.entries.map(e => e.automaticHold)).toEqual([undefined, "behind_held", "behind_held", "behind_held", undefined]);
  });

  it("promotes the picture and both texts in order on the first close", async () => {
    const f = await pictureAndTexts();
    const ids = [f.messageId, f.later, f.last];
    await f.save(ids);
    const { head } = await f.snapshot();
    expect(await head()).toBeNull();
    await f.ends(f.first, "succeeded");
    await f.close(f.first);
    const runs = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, f.first)));
    expect(runs.map(row => row.context?.wakeCommentIds)).toEqual([ids]);
  });

  it("still checks Interrupt before skipping a file and honors Queue after it is removed", async () => {
    const f = await pictureAndTexts();
    const intent = { state: "pending" as const, runId: f.first, revision: randomUUID() };
    await db.update(issueComments).set({ chatDeliveryIntent: { ...intent, mode: "interrupt" } }).where(eq(issueComments.id, f.messageId));
    expect(await (await f.snapshot()).head()).toBeNull();
    await f.save([f.later, f.last]);
    await db.update(issueComments).set({ chatDeliveryIntent: { ...intent, mode: "queue" } }).where(eq(issueComments.id, f.later));
    expect(await (await f.snapshot()).head()).toMatchObject({ commentId: f.last });
  });

  it.each(["removed", "deleted", "withdrawn", "claimed", "delivered", "acknowledged"])("lets the texts through once the picture is %s", async state => {
    const f = await pictureAndTexts();
    if (state === "removed") await f.save([f.before, f.later, f.last, f.other]);
    if (state === "deleted") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.messageId));
    if (state === "withdrawn") await db.update(issueComments).set({ chatDeliveryIntent: {
      mode: "interrupt", state: "withdrawn", runId: f.first, revision: randomUUID() } }).where(eq(issueComments.id, f.messageId));
    if (state === "claimed" || state === "delivered") await f.oldSeal(f.first);
    if (state === "delivered") await f.ends(f.first, "succeeded");
    if (state === "acknowledged") await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [f.messageId]: { status: "acknowledged", queueId: f.wakeId } } } }).where(eq(heartbeatRuns.id, f.first));
    const { board, head } = await f.snapshot(state === "delivered" ? await f.run(300) : f.first);
    expect(await head([f.before])).toMatchObject({ commentId: f.later });
    expect(board.entries.find(e => e.comment.id === f.later)?.automaticHold).toBeUndefined();
  });

  it("does not show or seal later texts as sent while the task is starting", async () => {
    const f = await pictureAndTexts();
    await f.ends(f.first, "failed");
    const starting = await f.run(1);
    const { board } = await f.snapshot(starting, "temporarily_unavailable");
    expect(board.firstTurnCommentIds).toEqual([f.before]);
    expect(board.entries.find(e => e.comment.id === f.later)?.automaticHold).toBe("next_run");
    const joined = await f.claim(starting);
    expect(joined).toContain("Compare with February.");
    expect(joined).not.toContain("And text");
  });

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

  async function installed(f: Awaited<ReturnType<typeof lost>>, runId = f.first) {
    const [asset] = await db.select().from(assets).where(eq(assets.companyId, f.companyId));
    await db.insert(activityLog).values({ companyId: f.companyId, actorType: "agent", actorId: f.agentId, runId,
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

  it("a retry with only the words in history takes the picture in, and returns it when it fails, too", async () => {
    const f = await lost(), retry = await retryWithHistory(f);
    expect(await f.delivered()).toBe(true);
    // The claim must have settled the old receipt already, without a second close to rescue it.
    expect(await f.claim(retry)).toContain("download_artifact");
    await f.event(retry, 1, "turn.started");
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    await f.close(f.first);
    await f.ends(retry, "failed");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 1, waiting: 0 });
  });

  async function addBoardOwner(companyId: string) {
    await db.insert(authUsers).values({ id: "sam", name: "Sam", email: "sam@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalId: "sam", principalType: "user", status: "active", membershipRole: "owner" });
  }

  type Watch = { id: string; name: string; at: string };
  async function lostSteer(outcome: "installed" | "stopped" | "unread", watch?: Watch) {
    const f = await lost({ running: true, steered: true, owner: watch ? "sam" : undefined });
    const now = new Date();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    if (outcome === "installed") await installed(f);
    if (watch) {
      const { companyId, agentId, taskId: issueId, first: runId } = f;
      await addBoardOwner(companyId);
      await db.insert(issues).values({ id: watch.id, companyId, identifier: watch.name, title: "Source", status: "in_progress" });
      const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
      await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(),
        monitor: { nextCheckAt: watch.at, notes: "Check the result", wakeWhen: [watch.name] } } });
    }
    const prior = watch ? (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.first)))[0]?.result : null;
    await f.ends(f.first, "failed", { ...prior, queuedSteeringAcknowledgements: { [f.messageId]: {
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

  it("restores the cancelled wake when a retry finds a lost steer of a picture, and takes the picture in", async () => {
    const f = await lostSteer("unread"), retry = await retryWithHistory(f);
    expect(await f.claim(retry)).toContain("download_artifact");
    const [returned] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId));
    expect(returned).toMatchObject({ status: "deferred_issue_execution", payload: { steeredWakeReleasedFromRun: f.first } });
    expect(queuedCommentIdsFromWakePayload(returned!.payload)).toEqual([f.messageId]);
  });

  it("does not silently strip the picture on replay of a task's seal after a switch to planning", async () => {
    const f = await lost({ running: true, sealed: true });
    for (const workMode of ["standard", "planning"]) {
      await db.update(issues).set({ workMode }).where(eq(issues.id, f.taskId));
      const repeat = await f.claim(f.first);
      expect(repeat).toContain("What is wrong here?");
      expect(repeat).toContain(workMode === "standard" ? "download_artifact" : "files that are no longer available to this turn");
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

  // The answer is there, but the step that gives the uncopied picture its request back can't take its lock.
  it.each(["steered", "first turn"])("a hand-back that fails on a task is made up for, and nothing passes it meanwhile: %s", async mode => {
    const steered = mode === "steered", f = await lost({ running: true, steered });
    const now = new Date(), turnId = `turn-of-${f.first}`;
    if (steered) await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, f.wakeId));
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.first, agentId: f.agentId, seq: 3, eventType: "item.completed", sourceEventId: randomUUID(),
      payload: { prpEvent: { turnId, itemId: `${turnId}:final`, payload: { kind: "agentMessage", channel: "final", text: "March checked.", answers: [f.openingId] } } } });
    await f.event(f.first, 4, "turn.completed");
    await f.ends(f.first, "succeeded", steered ? { queuedSteeringAcknowledgements: { [f.messageId]: {
      status: "acknowledged", queueId: f.wakeId, turnId, afterEventSeq: 1, acknowledgedAt: now.toISOString() } } } : {});
    const laterId = randomUUID();
    await db.insert(issueComments).values({ id: laterId, companyId: f.companyId, issueId: f.taskId, authorType: "user", authorUserId: "sam", body: "And April." });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "sam", payload: { issueId: f.taskId, commentId: laterId, _paperclipWakeContext: {
        issueId: f.taskId, taskId: f.taskId, source: "issue.comment", wakeReason: "issue_commented", commentId: laterId, wakeCommentId: laterId, wakeCommentIds: [laterId] } } });
    const others = () => db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, f.first)));
    const other = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      await other.transaction(async tx => {
        await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)).for("update");
        await f.close(f.first);
        expect(await others(), "the later text doesn't pass it").toEqual([]);
        expect((await pendingSteeredWakeReleases(db, { companyId: f.companyId })).map(run => run.id), "the worker finds it").toEqual([f.first]);
      });
    } finally { await other.$client.end({ timeout: 0 }); }
    await f.close(f.first);
    expect(await pendingSteeredWakeReleases(db, { companyId: f.companyId })).toEqual([]);
    const opened = (await others()).flatMap(row => row.context?.wakeCommentIds as string[]);
    expect(opened.filter(id => id === f.messageId), "once").toHaveLength(1);
    expect(opened[0]).toBe(f.messageId);
  }, 60_000);

  it("leaves no note for a task whose turn took in texts only", async () => {
    const f = await lost({ running: true, steered: true, file: false });
    await f.ends(f.first, "succeeded", { queuedSteeringAcknowledgements: { [f.messageId]: {
      status: "acknowledged", queueId: f.wakeId, turnId: `turn-of-${f.first}`, afterEventSeq: 1, acknowledgedAt: new Date().toISOString() } } });
    await ensureSteeredWakeRelease(db, { companyId: f.companyId, runId: f.first });
    expect(await pendingSteeredWakeReleases(db, { companyId: f.companyId })).toEqual([]);
  });

  async function sweep(companyId: string) {
    const service = heartbeatService(db);
    await service.resumeDeferredExecutionReceipts({ companyId, onError: error => { throw error; } });
    await service.drainActiveRunExecutions();
  }

  // Observe the durable run at the API/controller boundary. A no-op process
  // adapter would itself trigger unrelated missing-disposition repair runs.
  function queueOnApi() {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    onTestFinished(() => { vi.unstubAllEnvs(); });
  }

  async function finishedTaskTurn(copied = true, watch?: Watch) {
    queueOnApi();
    const f = await lostSteer(copied ? "installed" : "unread", watch);
    const { companyId, taskId: issueId, agentId, first: runId } = f;
    const turnId = `turn-of-${runId}`;
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 2, eventType: "item.completed", sourceEventId: randomUUID(),
      payload: { prpEvent: { turnId, itemId: `${turnId}:final`, payload: { kind: "agentMessage", channel: "final", text: "Checked.", answers: [copied ? f.messageId : f.openingId] } } } });
    await f.event(runId, 3, "turn.completed");
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
    await ensureSteeredWakeRelease(db, { companyId, runId });
    expect(await pendingSteeredWakeReleases(db, { companyId })).toHaveLength(1);
    await db.update(issues).set({ executionRunId: null, responsibleUserId: "sam" }).where(eq(issues.id, issueId));
    if (!watch) await addBoardOwner(companyId);
    await db.update(companies).set({ defaultResponsibleUserId: "sam" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('checked')"], cwd: process.cwd() } }).where(eq(agents.id, agentId));
    const next = () => db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, context: heartbeatRuns.contextSnapshot, wake: heartbeatRuns.wakeupRequestId })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const receipts = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), ne(agentWakeupRequests.id, f.wakeId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    return { ...f, next, receipts, heartbeat: heartbeatService(db) };
  }

  it.each(["read", "edited", "returned", "current", "new provider", "failed"])(
    "a retained task marks only earlier reads, not new instructions: %s", async state => {
      const f = await finishedTaskTurn(state !== "returned");
      const { companyId, taskId: issueId, agentId, first: runId, messageId } = f;
      await releaseUncoveredSteeredWakes(db, { companyId, runId });
      const session = randomUUID(), provider = randomUUID();
      const prior = { executionContinuation: { messages: [], coverage: { nativeSessionId: session, providerSessionId: provider } } };
      await db.update(heartbeatRuns).set({ nativeSessionId: session, status: state === "failed" ? "failed" : "succeeded",
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify(prior)}::jsonb` }).where(eq(heartbeatRuns.id, runId));
      if (state === "edited") await db.update(issueComments).set({ body: "Use a different month.", updatedAt: new Date(Date.now() + 1000) })
        .where(eq(issueComments.id, messageId));
      const latest = randomUUID();
      await db.insert(issueComments).values({ id: latest, companyId, issueId, authorType: "user", authorUserId: "sam", body: "One more thing." });
      const envelope = await buildExecutionContinuation({ db, companyId, issueId, agentId, previousContextRunId: runId,
        nativeSessionId: session, nativeProviderSessionId: state === "new provider" ? randomUUID() : provider,
        context: { issueId, wakeReason: "issue_reopened_via_comment", wakeCommentIds: state === "current" ? [messageId, latest] : [latest] },
        summary: null, exposeLowTrustRaw: false });
      expect(envelope.resumeDelta?.messages.map(message => message.id)).toEqual(expect.arrayContaining([messageId, latest]));
      expect(envelope.resumeDelta?.readByEarlierTurnIds ?? []).toEqual(state === "read" ? [messageId] : []);
      // What it has not read is owed, and so is one that was given back. One that joined a failed turn may have been acted on there.
      if (state !== "new provider") expect([messageId, latest].filter(id => envelope.resumeDelta?.owedMessageIds?.includes(id))).toEqual(state === "read" ? [latest] : [messageId, latest]);
      expect(envelope.resumeDelta?.cutTurnMessageIds ?? []).toEqual(state === "failed" ? [messageId] : []);
    });

  function board(companyId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: "sam", companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
    app.use("/api", approvalRoutes(db));
    app.use(errorHandler);
    return request(app);
  }

  async function finishPrerequisite(f: Awaited<ReturnType<typeof finishedTaskTurn>>, child: boolean) {
    const { companyId, taskId } = f;
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, title: "Get the numbers", status: "in_progress", parentId: child ? taskId : null });
    if (!child) {
      await db.insert(issueRelations).values({ companyId, issueId: id, relatedIssueId: taskId, type: "blocks" });
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, taskId));
    }
    const response = await board(companyId).patch(`/api/issues/${id}`).send({ status: "done" });
    expect(response.status, response.body.error).toBe(200);
    await waitForCondition("the completion wake", async () => (await f.receipts()).length > 0);
    return child ? { wakeReason: "issue_children_completed", completedChildIssueId: id }
      : { wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: id };
  }

  async function bookCheck(issueId: string) {
    const at = new Date(Date.now() - 1000);
    await db.update(issues).set({ monitorNextCheckAt: at, monitorNotes: "Check again", monitorScheduledBy: "assignee",
      executionPolicy: { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: at.toISOString(), notes: "Check again", scheduledBy: "assignee" } } }).where(eq(issues.id, issueId));
    return at;
  }

  async function interruptMonitorClear(check: () => Promise<unknown>) {
    await db.execute(sql`create function refuse_clear() returns trigger language plpgsql as $$
      begin if new.monitor_next_check_at is null then raise exception 'test interrupted clear'; end if; return new; end $$`);
    await db.execute(sql`create trigger refuse_clear before update of monitor_next_check_at on issues
      for each row execute function refuse_clear()`);
    try { await check(); }
    finally {
      await db.execute(sql`drop trigger refuse_clear on issues`);
      await db.execute(sql`drop function refuse_clear()`);
    }
  }

  it.each(["deferred", "already queued", "release before tick", "failed event clear"])(
    "a watched task closes after Check now saved a file-held booking: %s", async mode => {
      const at = new Date(Date.now() + 600_000).toISOString();
      const watch = { id: randomUUID(), name: `T${randomUUID().slice(0, 8).toUpperCase()}-1`, at };
      const f = await finishedTaskTurn(true, watch);
      const { companyId, taskId, agentId } = f;
      const api = board(companyId);
      await interruptMonitorClear(async () => api.post(`/api/issues/${taskId}/monitor/check-now`).send({}).expect(500));
      const checks = async () => (await f.receipts()).filter(w => w.reason === "issue_monitor_due");
      const [saved] = await checks();
      expect(saved?.status).toBe("deferred_issue_execution");
      if (mode === "already queued") await sweep(companyId);
      await api.patch(`/api/issues/${watch.id}`).send({ status: "done" }).expect(200);
      const current = async () => (await db.select().from(issues).where(eq(issues.id, taskId)))[0]!;
      expect((await current()).monitorNextCheckAt!.getTime()).toBeLessThan(Date.parse(at));
      if (mode === "release before tick") await sweep(companyId);
      if (mode === "failed event clear") await interruptMonitorClear(() => f.heartbeat.tickIssueMonitors());
      const tick = new Date(Date.now() + 360_000);
      await Promise.all([f.heartbeat.tickIssueMonitors(tick), heartbeatService(db).tickIssueMonitors(tick)]);
      await sweep(companyId);
      expect((await current()).monitorNextCheckAt).toBeNull();
      vi.unstubAllEnvs();
      const controller = heartbeatService(db);
      await controller.resumeQueuedRunsForAgent(companyId, agentId);
      await controller.drainActiveRunExecutions();
      const runs = (await f.next()).filter(row => row.context?.wakeReason === "issue_monitor_due");
      const event = { monitorEvent: watch.name + " is done.", monitorBookedFor: at };
      console.log("OBS watched check", mode, JSON.stringify(runs.map(run => [run.status, !!run.startedAt, run.context?.monitorEvent])));
      expect(runs).toMatchObject([{ wake: saved!.id, status: "succeeded", startedAt: expect.any(Date),
        context: { ...event, nextCheckAt: at, manualTrigger: true } }]);
      const delivered = await checks();
      expect(delivered).toMatchObject([{ id: saved!.id, idempotencyKey: `issue-monitor:${taskId}:${at}`,
        payload: { ...event, nextCheckAt: at, _paperclipWakeContext: event } }]);
      const runId = delivered[0]!.runId!;
      expect(await readNativeMonitorSource(db, { companyId, issueId: taskId, runId })).toBe(f.first);
      expect(await readNativeMonitorDelivery(db, { companyId, issueId: taskId, runId: f.first }))
        .toEqual({ wakeId: saved!.id, successorRunId: runId });
      const payload = await buildPaperclipWakePayload({ db, companyId, contextSnapshot: runs[0]!.context! });
      expect(renderPaperclipWakePrompt(payload)).toContain(event.monitorEvent);
    }, 90_000);

  it.each(["different notes", "same notes", "replace after failed clear", "reclaim after failed clear"])(
    "Check now and a second booking at the same instant: %s", async mode => {
      const f = await finishedTaskTurn();
      const { companyId, taskId, agentId } = f;
      const api = board(companyId), path = `/api/issues/${taskId}`;
      const at = new Date(Date.now() + 600_000);
      const current = async () => (await db.select().from(issues).where(eq(issues.id, taskId)))[0]!;
      const book = async (notes: string) => {
        await api.patch(path).send({ executionPolicy: { monitor: { nextCheckAt: at.toISOString(), notes } } }).expect(200);
        expect(await current()).toMatchObject({ monitorNextCheckAt: at, monitorNotes: notes });
      };
      const deliver = async () => {
        await sweep(companyId);
        vi.unstubAllEnvs();
        const controller = heartbeatService(db);
        await controller.resumeQueuedRunsForAgent(companyId, agentId);
        await controller.drainActiveRunExecutions();
      };
      const starts = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))
        .orderBy(heartbeatRuns.createdAt)).filter(run => run.contextSnapshot?.wakeReason === "issue_monitor_due")
        .map(run => [run.contextSnapshot?.monitorNotes, run.status, !!run.startedAt && run.stdoutExcerpt?.includes("checked")]);
      const first = "Check March", second = mode === "different notes" ? "Check April" : first;
      await book(first);
      if (mode.endsWith("failed clear")) {
        await interruptMonitorClear(async () => api.post(path + "/monitor/check-now").send({}).expect(500));
        expect((await current()).monitorNextCheckAt).toEqual(at);
      } else {
        await api.post(path + "/monitor/check-now").send({}).expect(200);
        expect((await current()).monitorNextCheckAt).toBeNull();
      }
      expect((await f.receipts()).map(w => w.status)).toEqual(["deferred_issue_execution"]);
      const reclaim = mode === "reclaim after failed clear";
      if (reclaim) await api.patch(path).send({ title: "A new title only" }).expect(200);
      else await book(second);
      await deliver();
      expect(await starts()).toEqual([[first, "succeeded", true]]);
      expect((await current()).monitorNextCheckAt).toEqual(at);
      queueOnApi();
      await heartbeatService(db).tickIssueMonitors(new Date(at.getTime() + 500));
      await deliver();
      expect((await current()).monitorNextCheckAt).toBeNull();
      const expected = reclaim ? [first] : [first, second];
      expect(await starts()).toEqual(expected.map(notes => [notes, "succeeded", true]));
      expect((await f.receipts()).filter(w => w.idempotencyKey === `issue-monitor:${taskId}:${at.toISOString()}`)).toHaveLength(expected.length);
    }, 90_000);

  it.each(["blocked", "wrong key", "failed clear", "already promoted", "scheduler lost"])(
    "a saved task monitor starts once with its own booking proof: %s", async fault => {
      const f = await finishedTaskTurn();
      const { companyId, taskId: issueId, agentId, heartbeat } = f;
      if (fault === "blocked" || fault === "wrong key") {
        const [blocker] = await db.insert(issues).values({ companyId, title: "Still waiting", status: "todo" }).returning();
        await db.insert(issueRelations).values({ companyId, issueId: blocker!.id, relatedIssueId: issueId, type: "blocks" });
      }
      const at = await bookCheck(issueId);
      const key = `issue-monitor:${issueId}:${at.toISOString()}`;
      const checks = async () => (await f.receipts()).filter(row => row.idempotencyKey === key && row.status !== "skipped");
      const retry = fault !== "blocked" && fault !== "wrong key";
      if (!retry) {
        await heartbeat.tickIssueMonitors();
      } else {
        // Stop just the consumption write, after admission has committed.
        const crash = fault === "scheduler lost";
        await db.execute(sql`create function interrupt_clear() returns trigger language plpgsql as $$
          begin if new.monitor_next_check_at is null and old.monitor_next_check_at is not null then
            ${crash ? sql`perform pg_advisory_xact_lock(74061);` : sql`raise exception 'test interrupted monitor clear';`}
          end if; return new; end $$`);
        await db.execute(sql`create trigger interrupt_clear before update of monitor_next_check_at on issues
          for each row execute function interrupt_clear()`);
        try {
          if (!crash) await heartbeat.tickIssueMonitors();
          else await db.transaction(async lock => {
            await lock.execute(sql`select pg_advisory_xact_lock(74061)`);
            const child = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
              import { createDb } from "@paperclipai/db";
              import { heartbeatService } from "./services/heartbeat.ts";
              const db = createDb(process.env.TEST_DATABASE);
              await heartbeatService(db).tickIssueMonitors();
              await db.$client.end();
            `], { cwd: join(import.meta.dirname, ".."), env: { ...process.env, TEST_DATABASE: temporary.connectionString }, stdio: "inherit" });
            const exit = once(child, "exit");
            try {
              await waitForCondition("the scheduler to reach the clear after committing the check", async () =>
                (await checks()).length === 1 && (await db.execute(sql`select 1 from pg_locks
                  where locktype = 'advisory' and objid = 74061 and not granted`)).length === 1, 90_000);
            } finally {
              child.kill("SIGKILL");
              expect((await exit)[1]).toBe("SIGKILL");
            }
          });
        } finally {
          await db.execute(sql`drop trigger interrupt_clear on issues`);
          await db.execute(sql`drop function interrupt_clear()`);
        }
      }
      const saved = await checks();
      expect(saved.map(row => row.status)).toEqual(["deferred_issue_execution"]);
      if (fault === "wrong key") await db.update(agentWakeupRequests).set({ idempotencyKey: randomUUID() })
        .where(eq(agentWakeupRequests.id, saved[0]!.id));
      if (fault === "already promoted") await sweep(companyId);
      if (retry) await heartbeat.tickIssueMonitors(new Date(Date.now() + (fault === "scheduler lost" ? 360_000 : 60_000)));
      await sweep(companyId);
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.monitorNextCheckAt).toBeNull();
      vi.unstubAllEnvs();
      const controller = heartbeatService(db);
      await controller.resumeQueuedRunsForAgent(companyId, agentId);
      await controller.drainActiveRunExecutions();
      const runs = (await f.next()).filter(row => row.context?.nextCheckAt === at.toISOString());
      console.log("OBS monitor", fault, runs.map(run => [run.status, !!run.startedAt]));
      if (fault === "wrong key") {
        expect(runs).toMatchObject([{ status: "cancelled", startedAt: null }]);
      } else {
        expect(runs).toMatchObject([{ wake: saved[0]!.id, status: "succeeded", startedAt: expect.any(Date) }]);
        expect((await checks()).map(row => row.id)).toEqual([saved[0]!.id]);
      }
    }, 120_000);

  it.each(["child", "blocker", "monitor", "assignment", "approval", "decision", "automation"])(
    "a task file hold saves a start without a comment exactly once: %s", async source => {
      const f = await finishedTaskTurn();
      const { companyId, taskId: issueId, agentId, heartbeat } = f;
      let expected: Record<string, unknown>;
      if (source === "child" || source === "blocker") {
        expected = await finishPrerequisite(f, source === "child");
      } else if (source === "approval") {
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
        const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
          requestedByAgentId: agentId, payload: { title: "Proceed?" } }).returning();
        await issueApprovalService(db).link(issueId, approval!.id, { userId: "sam" });
        const response = await board(companyId).post(`/api/approvals/${approval!.id}/approve`).send({});
        expect(response.status, response.body.error).toBe(200);
        expected = { wakeReason: "approval_approved", approvalId: approval!.id, reviewPathLost: true };
      } else if (source === "monitor") {
        const at = await bookCheck(issueId);
        await heartbeat.tickIssueMonitors(new Date());
        expected = { wakeReason: "issue_monitor_due", nextCheckAt: at.toISOString() };
      } else {
        const reason = source === "assignment" ? "issue_assigned" : source === "decision" ? "decision_decided" : "issue_status_changed";
        expected = { wakeReason: reason };
        await heartbeat.wakeup(agentId, { source: source === "assignment" ? "assignment" : "automation", triggerDetail: "system",
          reason, payload: { issueId }, requestedByActorType: "system", contextSnapshot: { issueId, wakeReason: reason } });
      }
      expect(await f.next()).toEqual([]);
      const saved = await f.receipts();
      expect.soft(saved.map(row => row.status)).toEqual(["deferred_issue_execution"]);
      // A release may commit and the server die before it drains. Recovery must find the start on its own.
      if (source === "automation") await releaseUncoveredSteeredWakes(db, { companyId, runId: f.first });
      await sweep(companyId);
      await sweep(companyId);
      if (source === "monitor") {
        expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.monitorNextCheckAt).toBeNull();
        await heartbeat.tickIssueMonitors(new Date(Date.now() + 3_600_000));
      }
      expect(await f.next()).toMatchObject([{ status: "queued", wake: saved[0]!.id, context: expected }]);
      expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });

      // Now let a controller actually start it. The stand-in command does not
      // update the task; subsequent disposition repairs are separate requests.
      vi.unstubAllEnvs();
      const controller = heartbeatService(db);
      await controller.resumeQueuedRunsForAgent(companyId, agentId);
      await controller.drainActiveRunExecutions();
      const starts = (await f.next()).filter(run => run.context?.wakeReason === expected.wakeReason || run.wake === saved[0]!.id);
      expect(starts).toMatchObject([{ wake: saved[0]!.id, startedAt: expect.any(Date), context: expected }]);
    }, 60_000);

  it("a task file hold does not turn recurring liveness checks into extra work", async () => {
    const f = await finishedTaskTurn();
    const { companyId, agentId, taskId: issueId } = f;
    const check = () => f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", payload: { issueId, mutation: "assigned_work_invariant" },
      contextSnapshot: { issueId, wakeReason: "issue_continuation_needed", source: "issue.assigned_work_invariant", previousRunId: f.first } });
    await check();
    await check();
    expect((await f.receipts()).map(row => row.status)).toEqual(["skipped"]);
    await sweep(companyId);
    expect(await f.next()).toEqual([]);
    await check();
    expect(await f.next()).toMatchObject([{ status: "queued", context: { wakeReason: "issue_continuation_needed" } }]);
  }, 60_000);

  it("a task file hold puts an unread picture before the child result", async () => {
    const f = await finishedTaskTurn(false);
    const expected = await finishPrerequisite(f, true);
    await f.close(f.first);
    const first = await f.next();
    expect(first).toMatchObject([{ wake: f.wakeId, context: { wakeCommentIds: [f.messageId] } }]);
    const [picture] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, f.wakeId));
    await f.ends(picture!.id, "succeeded");
    await f.close(picture!.id);
    await sweep(f.companyId);
    const next = await f.next();
    expect(next).toHaveLength(2);
    expect(next.find(row => row.wake !== f.wakeId)?.context).toMatchObject(expected);
  }, 60_000);

  it("a task file hold expires without another send even if release still fails", async () => {
    const f = await finishedTaskTurn();
    const { companyId, taskId: issueId, agentId } = f;
    const reason = "issue_status_changed";
    await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason, payload: { issueId },
      requestedByActorType: "system", contextSnapshot: { issueId, wakeReason: reason } });
    expect(await f.next()).toEqual([]);
    await db.transaction(async lock => {
      await lock.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)).for("update");
      const deadlines: number[] = [];
      const retry = () => f.heartbeat.resumeDeferredExecutionReceipts({ companyId, steeredRunId: f.first,
        onDeferredDeadline: at => deadlines.push(at), onError: error => { throw error; } });
      await retry();
      expect(deadlines).toHaveLength(1);
      expect(await f.next()).toEqual([]);
      // Advance the finish past the cap. Only the worker's scheduled retry runs.
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 901_000) }).where(eq(heartbeatRuns.id, f.first));
      await retry();
      await f.heartbeat.drainActiveRunExecutions();
      expect(await pendingSteeredWakeReleases(db, { companyId })).toHaveLength(1);
      expect(await f.next()).toMatchObject([{ status: "queued", context: { wakeReason: reason } }]);
    });
    await sweep(companyId);
    expect(await f.next()).toHaveLength(1);
  }, 60_000);

  async function handover(f: Awaited<ReturnType<typeof lost>>) {
    const { companyId, taskId: issueId } = f;
    const [next] = await db.insert(agents).values({ companyId, name: "Next", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const move = (toAgentId: string | null) => db.transaction(async tx => {
      const [task] = await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      await handOverWaitingStarts(tx as never, { companyId, issueId, fromAgentId: task!.assigneeAgentId, toAgentId });
      // As services/issues.ts does next: what was not handed over ends.
      await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.agentId, f.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await tx.update(issues).set({ assigneeAgentId: toAgentId, executionRunId: null }).where(eq(issues.id, issueId));
    });
    const waiting = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wake => [wake.agentId, wake.requestedByActorId, queuedCommentIdsFromWakePayload(wake.payload)]);
    const close = () => releaseUncoveredSteeredWakes(db, { companyId, runId: f.first });
    return { next: next!.id, move, waiting, close };
  }

  // At the hand-over a message the turn has begun with counts as taken; one it had only sealed goes along at once.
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

  it("keeps the text beside a picture while the task has no holder", async () => {
    const f = await lost({ running: true, sealed: true, beside: "text" });
    const h = await handover(f);
    await h.move(null);
    await f.ends(f.first, "failed");
    expect(await h.close()).toEqual([f.messageId]);
    expect(await h.waiting()).toEqual([]);
    await h.move(h.next);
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

  it.each(["lock", "crash", "moved", "unassigned"])(
    "a task file hold survives an interrupted hand-over: %s", async fault => {
      const f = await lostSteer("unread");
      const h = await handover(f);
      const { companyId, taskId: issueId, first: runId } = f;
      await h.move(h.next);
      await ensureSteeredWakeRelease(db, { companyId, runId });
      const kept = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)))[0]!.error;
      if (fault === "crash") {
        // Kill a separate release process on return from the real COMMIT, before it can take the task lock.
        const child = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
          import { createDb } from "@paperclipai/db";
          import { releaseUncoveredSteeredWakes } from "./services/steered-wake-release.ts";
          const db = createDb(process.env.TEST_DATABASE);
          const commit = db.transaction.bind(db);
          db.transaction = async (...args) => {
            await commit(...args);
            process.kill(process.pid, "SIGKILL");
          };
          await releaseUncoveredSteeredWakes(db, ${JSON.stringify({ companyId, runId })});
        `], { cwd: join(import.meta.dirname, ".."), env: { ...process.env, TEST_DATABASE: temporary.connectionString }, stdio: "inherit" });
        expect((await once(child, "exit"))[1]).toBe("SIGKILL");
      } else {
        await db.transaction(async lock => {
          // The new holder's FK blocks only the second transaction, on insertion of the new request.
          await lock.select().from(agents).where(eq(agents.id, h.next)).for("update");
          const closer = createDb(temporary.connectionString, { maxConnections: 1 });
          try {
            await closer.execute(sql`set lock_timeout = '200ms'`);
            await release({ companyId, runId }, closer); // exhaust the queue's four attempts
          } finally { await closer.$client.end({ timeout: 0 }); }
        });
      }
      expect(await kept()).toBe(KEPT_FOR_NEXT_HOLDER);
      expect(await h.waiting()).toEqual([]);
      expect.soft(await pendingSteeredWakeReleases(db, { companyId })).toHaveLength(1);
      const next = fault === "moved" ? (await db.insert(agents).values({ companyId, name: "Third", status: "idle",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning())[0]!.id : h.next;
      if (fault === "moved" || fault === "unassigned") await h.move(fault === "moved" ? next : null);
      await sweep(companyId);
      await sweep(companyId);
      if (fault === "unassigned") {
        expect(await h.waiting()).toEqual([]);
        await h.move(h.next);
      }
      expect(await pendingSteeredWakeReleases(db, { companyId })).toEqual([]);
      expect(await h.waiting()).toEqual([[next, "sam", [f.messageId]]]);
    }, 120_000);

  it("a task file hold cannot strand the new holder's assignment after fifteen minutes", async () => {
    const f = await lostSteer("unread");
    const h = await handover(f);
    const { companyId, taskId: issueId, first: runId } = f;
    await h.move(h.next);
    await db.update(issues).set({ responsibleUserId: "sam" }).where(eq(issues.id, issueId));
    queueOnApi();
    await ensureSteeredWakeRelease(db, { companyId, runId });
    await heartbeatService(db).wakeup(h.next, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      requestedByActorType: "system", payload: { issueId }, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    const starts = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, h.next));
    await db.transaction(async lock => {
      await lock.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)).for("update");
      await sweep(companyId);
      expect(await starts()).toEqual([]);
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 901_000) }).where(eq(heartbeatRuns.id, runId));
      await sweep(companyId);
      expect(await starts()).toMatchObject([{ status: "queued", contextSnapshot: { wakeReason: "issue_assigned" } }]);
    });
    await sweep(companyId);
    expect(await h.waiting()).toEqual([[h.next, "sam", [f.messageId]]]);
  }, 60_000);

  async function assignment(owner: string) {
    const f = await lost({ owner, running: true, sealed: true, beside: "text" });
    const { companyId, taskId: issueId } = f;
    const h = await handover(f);
    await h.move(h.next);
    await f.ends(f.first, "failed");
    expect(await h.waiting()).toEqual([[h.next, "sam", f.messageIds]]);
    const [agent] = await db.update(agents).set({ status: "running" }).where(eq(agents.id, h.next)).returning();
    const context = { issueId, taskId: issueId, wakeReason: "issue_assigned" };
    const preparation = createHeartbeatRunPreparation(db);
    const issueContext = await preparation.getIssueExecutionContext(companyId, issueId);
    const responsibleUserId = await preparation.resolveResponsibleUserIdForRunSeed({ companyId, contextSnapshot: context, issueContext,
      source: "assignment", requestedByActorType: "user", requestedByActorId: "dispatcher", routineEnvContext: await preparation.getRoutineEnvForExecutionIssue(companyId, issueContext) });
    expect(responsibleUserId).toBe(owner);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: h.next, nativeIssueId: issueId, invocationSource: "assignment", responsibleUserId,
      status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(), startedAt: new Date(), contextSnapshot: context }).returning();
    const [issue] = await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId)).returning();
    return { f, h, run: run!, agent: agent!, issue: issue!, context, preparation, issueContext };
  }

  it("gives the assignment only the owner's request in the native completion contract", async () => {
    const home = createIsolatedTestHome(), prior = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    try {
      const { f, run, agent, issue, context, preparation, issueContext } = await assignment("owner");
      const issuesSvc = issueService(db);
      const prepared = await prepareHeartbeatTaskContext(db, { run, agent, task: { issueRef: issueContext, issueContext, context, taskSession: null },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
        services: { issuesSvc, getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
      const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: issue.id, heartbeatRunId: run.id }).returning();
      const selected = await selectHeartbeatRuntime(db, { run, agent, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run,
        enabled: true, runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
        task: { issueRef: issue, issueContext, context, ...prepared, acceptedPlanContinuationWake: false },
        session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
        workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
          executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
        config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
          issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
        recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc, runtimeEnv: {}, onAdapterEvent: async () => {},
        onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {} });
      if (!selected.selected || !selected.nativeExecution) throw new Error("Expected a native assignment");
      expect(selected.nativeExecution.completionContract.contract.criteria.map(c => c.requirement)).toEqual(["Check March."]);
      expect(prepared.executionContinuation?.objective).toBe("Check March.");
      expect(prepared.executionContinuation?.messages.map(m => m.id)).toEqual([f.openingId]);
    } finally {
      if (prior === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = prior;
      home.cleanup();
    }
  }, 60_000);

  it("does not adopt a request refused on its writer's access", async () => {
    const { f, run, agent, issue, context } = await assignment("owner");
    await db.update(agentWakeupRequests).set({ status: "cancelled", error: NOT_ON_THEIR_ACCESS, finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.agentId, agent.id), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    const envelope = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: issue.id, agentId: agent.id, runId: run.id,
      context, summary: null, exposeLowTrustRaw: false });
    expect(envelope.messages.map(m => m.id)).toEqual([f.openingId]);
    expect(envelope.objective).toBe("Check March.");
  });

  it("includes both messages in the writer's own continuation after promotion", async () => {
    const { f, agent, issue } = await assignment("owner");
    const [promoted] = await db.update(agentWakeupRequests).set({ status: "queued" })
      .where(and(eq(agentWakeupRequests.agentId, agent.id), eq(agentWakeupRequests.status, "deferred_issue_execution"))).returning();
    const envelope = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: issue.id, agentId: agent.id,
      context: promoted!.payload!._paperclipWakeContext as Record<string, unknown>, summary: null, exposeLowTrustRaw: false });
    expect(envelope.messages.map(m => m.id)).toEqual([f.openingId, ...f.messageIds]);
    expect(envelope.objective).toBe("What is wrong here?");
  });

  it("leaves even the same writer's picture waiting in the board view and at the first-turn seal", async () => {
    const { f, h, run, issue } = await assignment("sam");
    const board = await readBoardQueuedComments({ executor: db, issue, activeRun: run, steeringDisposition: "temporarily_unavailable",
      actor: { actorType: "user", actorId: "sam", agentId: null, runId: null, agentApiKeyId: null } });
    expect(board.entries.map(entry => entry.comment.id)).toEqual(f.messageIds);
    const joined = await claimFirstTurnQueuedInput(db, { companyId: f.companyId, issueId: issue.id, agentId: h.next, runId: run.id });
    expect({ sent: board.firstTurnCommentIds ?? [], joined }).toEqual({ sent: [], joined: null });
    expect(await h.waiting()).toEqual([[h.next, "sam", f.messageIds]]);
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

  it("goes into a new retry that begins before the lost run is closed, and gets no run of its own beside it", async () => {
    const f = await lost(), retry = await f.run(300, { retryOfRunId: f.first });
    expect(await f.claim(retry)).toContain("download_artifact");
    await f.event(retry, 1, "turn.started");
    await f.close(f.first);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 1 });
    await installed(f, retry);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: retry, agentId: f.agentId, seq: 2, eventType: "item.completed", sourceEventId: randomUUID(),
      payload: { prpEvent: { turnId: `turn-of-${retry}`, itemId: "answer:final", payload: { kind: "agentMessage", channel: "final", text: "The total is off by one.", answers: [] } } } });
    await f.event(retry, 3, "turn.completed");
    await f.ends(retry, "succeeded");
    await f.close(retry);
    expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.taskId));
    expect(comments.filter(row => row.authorType === "system")).toHaveLength(0);
  });

  it.each([["after a person's Stop", { stopped: true }], ["without a file", { file: false }], ["when its turn ended", { answered: true }]] as const)(
    "starts nothing by itself, as before: %s", async (_when, input) => {
      const f = await lost(input);
      await f.close(f.first);
      expect(await f.owners()).toEqual({ runs: 0, waiting: 0 });
    });
});
