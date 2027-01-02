import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { conversationReplay, prepareConversationTurn } from "../services/agent-conversations.js";
import { recordNativeLocalProcessStop } from "../services/native-local-process-stop.js";
import { heartbeatService } from "../services/heartbeat.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("Interrupt with a queued chat reset", () => {
  const ctx = useEmbeddedPostgres("chat-interrupt-reset-");
  const previous = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(() => { process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; });
  afterAll(() => {
    if (previous === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previous;
  });

  // The Interrupt transaction has stopped the reply and marked the oldest receipt.
  // The native controller hasn't finished saving yet. No restore hold exists *yet*.
  async function interrupted(messages: string[]) {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Interrupt chat");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), queueId = randomUUID();
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" });
    const start = Date.now() - 30_000;
    const at = (i: number) => new Date(start + i * 1000);
    const ids = messages.map(() => randomUUID());
    const requestedAt = at(10).toISOString();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      invocationSource: "on_demand", runtimeMode: "native", status: "cancelled", errorCode: "operator_interrupted",
      createdAt: at(0), startedAt: at(0), finishedAt: at(11), contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      resultJson: { operatorInterrupted: true, interruptionSource: "issue_comment_interrupt", interruptedIssueId: issueId,
        interruptedByActorType: "user", interruptedByActorId: userId, queuedCommentInterruptQueueId: queueId,
        cancellation: { expected: true, source: "queued_message", reason: "Interrupted to send queued messages",
          initiator: { type: "user", id: userId }, recordedAt: requestedAt } } });
    const exited = spawnSync(process.execPath, ["-e", ""]);
    expect(exited.status).toBe(0);
    expect(await db.transaction(tx => recordNativeLocalProcessStop(tx as unknown as typeof db, {
      id: runId, companyId, agentId, runtimeMode: "native", processPid: exited.pid,
      processGroupId: null, processStartedAt: at(0),
    }))).toBe(true);
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed",
      leaseOwner: "native-finalizer:writer", leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(issueComments).values({ companyId, issueId, authorAgentId: agentId, authorType: "agent",
      body: "unfinished reply", createdAt: at(1) });
    for (const [index, body] of messages.entries()) {
      const commentId = ids[index]!;
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: userId, authorType: "user",
        body, clientRequestId: randomUUID(), createdAt: at(index + 2) });
      await db.insert(agentWakeupRequests).values({ id: index ? randomUUID() : queueId, companyId, agentId,
        status: "deferred_issue_execution", source: "on_demand", triggerDetail: "manual", reason: "issue_execution_deferred",
        requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(index + 2),
        idempotencyKey: `conversation-comment:${commentId}`, payload: { issueId, commentId, mutation: "comment",
          _paperclipWakeContext: { issueId, commentId, wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] },
          ...(!index && { queuedCommentInterrupt: { actorId: userId, requestedAt, targetRunId: runId } }) } });
    }
    const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), ne(heartbeatRuns.id, runId)));
    const receipts = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)).orderBy(agentWakeupRequests.requestedAt);
    return { companyId, issueId, queueId, runId, ids, successors, receipts };
  }

  async function openCard(f: { companyId: string; issueId: string; runId: string }, kind: "ask_user_questions" | "request_confirmation") {
    await ctx.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind, status: "pending",
      continuationPolicy: "wake_assignee", sourceRunId: f.runId, payload: kind === "request_confirmation" ? { version: 1, prompt: "Go on?" }
        : { version: 1, questions: [{ id: "which", prompt: "Which one?", selectionMode: "single",
            options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } });
  }

  it("keeps a plain Interrupt waiting for the open question", async () => {
    const f = await interrupted(["first after"]);
    await openCard(f, "ask_user_questions");
    await ctx.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      failureCode: "native_retry_cancelled" }).where(eq(nativeRunFinalizations.runId, f.runId));
    await heartbeatService(ctx.db).resumeQueuedCommentInterrupt(f.companyId, f.queueId);
    expect(await f.successors()).toHaveLength(0);
    expect((await f.receipts())[0]?.payload?.executionWait).toMatchObject({ reason: "decision_pending" });
  }, 60_000);

  it("does not spend the reset over an unresolved file restore hold", async () => {
    const f = await interrupted(["/new", "first after"]);
    const restore = { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [randomUUID()] } };
    const [source] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.update(heartbeatRuns).set({ resultJson: { ...source!.resultJson, ...restore } })
      .where(eq(heartbeatRuns.id, f.runId));
    await ctx.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
      failureCode: "native_retry_cancelled" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [hold] = await ctx.db.insert(issueRecoveryActions).values({
      companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", ownerType: "system",
      cause: "native_continuation_requires_reconciliation", fingerprint: f.runId, nextAction: "Inspect the files.",
      evidence: { runId: f.runId, ...restore },
    }).returning();
    await heartbeatService(ctx.db).resumeQueuedCommentInterrupt(f.companyId, f.queueId);
    expect(await f.successors()).toHaveLength(0);
    expect((await f.receipts())[0]).toMatchObject({ status: "deferred_issue_execution",
      payload: { executionWait: { recoveryActionId: hold!.id } } });
  }, 60_000);

  it.each([
    { name: "one message", messages: ["/new", "first after"], restart: false },
    { name: "two messages across a worker restart", messages: ["/new", "first after", "second after"], restart: true },
    { name: "plain Interrupt", messages: ["first after"], restart: false },
    { name: "an open question", messages: ["/new", "first after"], restart: false, card: "ask_user_questions" as const },
    { name: "an open confirmation", messages: ["/new", "first after"], restart: false, card: "request_confirmation" as const },
  ])("$name: wait for save, then consume the head once", async ({ messages, restart, card }) => {
    const f = await interrupted(messages);
    if (card) await openCard(f, card);
    const worker = heartbeatService(ctx.db);
    await worker.resumeQueuedCommentInterrupt(f.companyId, f.queueId);
    const pending = await f.receipts();
    expect(pending.map(r => r.status)).toEqual(messages.map(() => "deferred_issue_execution"));
    expect(pending[0]?.payload?.executionWait).toMatchObject({ reason: "controller_settling" });
    expect(await f.successors()).toHaveLength(0);

    const db = restart ? createDb(ctx.connectionString) : ctx.db;
    try {
      const next = restart ? heartbeatService(db) : worker;
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
        failureCode: "native_retry_cancelled" }).where(eq(nativeRunFinalizations.runId, f.runId));
      if (restart) {
        // A new worker discovers the saved receipt by age, without the Interrupt caller.
        await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) })
          .where(eq(agentWakeupRequests.id, f.queueId));
        await next.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: err => { throw err; } });
      } else {
        await next.resumeQueuedCommentInterrupt(f.companyId, f.queueId);
      }
      const runs = await f.successors();
      const head = (await f.receipts())[0];
      expect(runs.map(r => r.contextSnapshot?.wakeCommentIds), JSON.stringify(head?.payload?.executionWait)).toEqual([[f.ids[0]]]);
      expect(head).toMatchObject({ status: "coalesced", runId: runs[0]!.id });
      // A late notification from the old worker must not duplicate the reset.
      await worker.resumeQueuedCommentInterrupt(f.companyId, f.queueId);
      expect((await f.successors()).map(r => r.id)).toEqual([runs[0]!.id]);
      const waiting = (await f.receipts()).filter(r => r.status === "deferred_issue_execution");
      expect(waiting.map(r => r.payload?.commentId)).toEqual(f.ids.slice(1));
      if (messages[0] !== "/new") return;
      expect((await prepareConversationTurn(db, runs[0]!)).reset).toBe(true);
      const cards = await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
        .where(eq(issueThreadInteractions.issueId, f.issueId));
      expect(cards).toEqual(card ? [{ status: card === "ask_user_questions" ? "expired" : "pending" }] : []);
      const [chat] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(chat).toMatchObject({ conversationBoundaryCommentId: f.ids[0], conversationSessionGeneration: 1 });
      const replay = await conversationReplay(db, f.companyId, f.issueId, null, f.ids.at(-1));
      expect(replay).not.toContain("unfinished reply");
      expect(replay.match(/(?:first|second) after/g)).toEqual(messages.slice(1));
    } finally {
      if (restart) await db.$client.end();
    }
  }, 60_000);
});
