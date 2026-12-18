// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agents, authUsers, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { createHeartbeatRunPreparation } from "./heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "./heartbeat/task-context.js";
import { issueService } from "./issues.js";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInRunContext } from "../lib/queued-comment-context.js";
import { buildNativeExecutionInput } from "./native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "./native-runtime/runtime-context.test-fixture.js";
import { buildNativeModelEnvelope } from "../vendor/paperclip-runner/index.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

type Notices = {
  interruptionNoticeForTurn(db: unknown, context: Record<string, unknown>, turn: { companyId: string; resumedSession: boolean; previousRunId: string | null | undefined }): Promise<unknown>;
};
// This change's own module, read so that the build before (which has none) still runs each case.
const notices = async () => await import("./native-runtime/interruption-notice.js").catch(() => null) as Notices | null;
// The approved text, verbatim.
const NOTICE_TEXT = "Your previous turn was cut when its sandbox stopped. The last tool call may or may not have completed: check its effect before you repeat it. The person's last message above still needs its answer. Continue from where you were.";

/**
 * A kept Pi session whose cut turn had already received the person's message resumes the conversation that holds it. Its next turn gets a
 * fixed notice instead of that message again; every other continuation is unchanged, and the message is never lost. Real Postgres, the
 * real recovery restore, task preparation and native execution input; PARTIAL: no Runner or provider runs.
 */
suite("a kept session's cut turn: the interruption notice, never the prompt again", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", alice = "", bob = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-interruption-notice-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); alice = randomUUID(); bob = randomUUID();
    await db.insert(authUsers).values([alice, bob].map(id => ({ id, name: id === alice ? "Alice" : "Bob", email: `${id}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "INN", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: alice });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, agent_task_sessions, chat_conversations, issue_approvals, approvals,
      issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issue_comments, issues cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function comment(issueId: string, author: string, body: string) {
    // A message exists before the run that received it started (the cut run starts well after it).
    const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author, body,
      createdAt: new Date(Date.now() - 30 * 60_000), updatedAt: new Date(Date.now() - 30 * 60_000) }).returning();
    return row!.id;
  }

  /**
   * A Pi run of the task that received `owed` as its own input, started its provider turn, and was cut off (a transient failure, the way staging
   * leaves it: its own sealed checkpoint, the task's saved session pointing at it), with the board recovery action that restores it. `filed`: its
   * turn had finished (its reply is in the session) before the run failed. `receipt`: a Paperclip API call it made, recorded in its result.
   */
  async function cutRun(input: { issueId: string; owed: string[]; filed?: boolean; receipt?: Record<string, unknown>; runId?: string; steered?: string[]; events?: string[] }) {
    const runId = input.runId ?? randomUUID(), sessionId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    const failed = { id: runId, companyId, agentId, invocationSource: "assignment", issueId: input.issueId, nativeIssueId: input.issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: "native_session_interrupted",
      error: "runner_ingress_auth_failed: Runner ingress did not complete PRP authentication",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: alice,
      nativePhase: "terminal_failure", contextSnapshot: withQueuedCommentIdsInRunContext({ issueId: input.issueId, wakeReason: "issue_commented" }, input.owed),
      ...(input.receipt || input.steered ? { resultJson: { ...(input.receipt ? { apiToolReceipts: { [randomUUID()]: input.receipt } } : {}),
        // A message steered into the cut turn and acknowledged while queued: owed again, but never part of the turn's own input.
        ...(input.steered ? { queuedSteeringAcknowledgements: Object.fromEntries(input.steered.map(id => [id, { status: "acknowledged" }])) } : {}) } } : {}),
      runnerProfileJson: { sessionCheckpoint: { sessionId, driverKind: "pi_rpc", providerSessionId: "provider-session",
        identity: { companyId, issueId: input.issueId, runId, agentId, sessionId } } } } satisfies typeof heartbeatRuns.$inferInsert;
    if (input.runId) await db.update(heartbeatRuns).set(failed).where(eq(heartbeatRuns.id, runId));
    else await db.insert(heartbeatRuns).values(failed);
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: finishedAt }).where(eq(issues.id, input.issueId));
    const [{ statusVersion }] = await db.select({ statusVersion: issues.statusVersion }).from(issues).where(eq(issues.id, input.issueId)) as [{ statusVersion: number }];
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: input.issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    // By default the cut run's provider accepted its turn (turn.started). `events` replaces that with other recorded events only (a session opened and restored, no turn accepted).
    for (const [index, eventType] of (input.events ?? ["turn.started"]).entries()) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType, seq: index + 1 });
    // A filed turn had finished: its provider turn completed (its reply is in the session), then the run failed before the reply was delivered.
    if (input.filed) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType: "turn.completed", seq: (input.events ?? [0]).length + 1 });
    await db.delete(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, input.issueId)));
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: input.issueId, sessionParamsJson: { sessionId }, lastRunId: runId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: input.issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
      returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt, evidence: { runId, originalFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion } } });
    return runId;
  }

  async function task() {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "in_progress", assigneeAgentId: agentId });
    return issueId;
  }

  /** The recovery restores the cut run into one continuation and delivers it (the agent's only slot is taken, so it waits queued). */
  async function continuationOf(sourceRunId: string) {
    await settleUnrecoverableExecutions(db);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, sourceRunId));
    expect(next).toBeDefined();
    return next!;
  }

  /**
   * The turn the continuation sends when it resumes the cut run's session, as runtime selection builds it: the real task preparation, the
   * notice for this turn (this change), the real native execution input and the model envelope the Runner submits.
   */
  async function resumedTurn(next: typeof heartbeatRuns.$inferSelect, issueId: string, cutRunId: string) {
    const context = { ...(next.contextSnapshot as Record<string, unknown>) };
    const preparation = createHeartbeatRunPreparation(db);
    const issueContext = await preparation.getIssueExecutionContext(companyId, issueId);
    await prepareHeartbeatTaskContext(db, { run: { id: next.id }, agent: { id: agentId, companyId, adapterType: "paperclip_runner" },
      task: { issueRef: issueContext as never, issueContext: issueContext as never, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
    const notice = await (await notices())?.interruptionNoticeForTurn(db, context, { companyId, resumedSession: true, previousRunId: cutRunId }) ?? null;
    let delivered: Record<string, string> = {};
    const input = buildNativeExecutionInput({
      companyId, runId: next.id, agentId,
      issue: { id: issueId, identifier: null, title: "Ship the release notes", description: null, workMode: "standard" },
      taskPrompt: String(context.paperclipTaskMarkdown ?? "# Ship the release notes"),
      wakePayload: context.paperclipWake,
      workspace: { id: next.id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider: "codex", codexReasoningEffort: "high", codexWebSearch: "disabled", planningContext: null,
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: `paperclip.run-result.v${1}`,
        contract: { revision: "1", objective: "Deliver the requested work", criteria: [{ id: "output", requirement: "Deliver the requested work" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
      resumedSession: true, previousTurn: { runId: cutRunId, task: { title: "Ship the release notes", description: null } },
      onDeliveredContinuationMessages: (_prompt, map) => { delivered = map; },
      ...(notice ? { interruptionNotice: notice } : {}),
    } as Parameters<typeof buildNativeExecutionInput>[0]);
    return { context, sent: JSON.stringify(buildNativeModelEnvelope(input, { resumedSession: true })), delivered };
  }

  it("RED: a kept continuation after a turn cut mid-tool that had received alice's message gets the fixed notice, not her message again", async () => {
    const issueId = await task();
    const message = `Please publish the March numbers ${randomUUID().slice(0, 8)}`;
    const owed = await comment(issueId, alice, message);
    const cut = await cutRun({ issueId, owed: [owed], receipt: { state: "executing", toolName: "publish_document", operationId: "publishDocument" } });
    const next = await continuationOf(cut);
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { kept: (next.contextSnapshot as Record<string, unknown>).keptSessionContinuation === true,
      owedStillItsInput: queuedCommentIdsFromRunContext(next.contextSnapshot).includes(owed),
      sendsMessageAgain: turn.sent.includes(message), sendsNotice: turn.sent.includes(NOTICE_TEXT), listsToolCall: turn.sent.includes("publish_document"),
      markedDelivered: Object.keys(turn.delivered).includes(owed) };
    console.log("OBS cut-kept", JSON.stringify(observed));
    expect(observed).toEqual({ kept: true, owedStillItsInput: true, sendsMessageAgain: false, sendsNotice: true, listsToolCall: false, markedDelivered: true });
  }, 60_000);

  // A turn that had FINISHED (its reply is in the session) keeps the unchanged path: no notice, the message as before.
  it("a turn that had finished is unchanged: no notice, the person's message as before", async () => {
    const issueId = await task();
    const message = `Summarise the launch notes ${randomUUID().slice(0, 8)}`;
    const owed = await comment(issueId, alice, message);
    const cut = await cutRun({ issueId, owed: [owed], filed: true });
    const next = await continuationOf(cut);
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { kept: (next.contextSnapshot as Record<string, unknown>).keptSessionContinuation === true, notice: (next.contextSnapshot as Record<string, unknown>).interruptionNotice ?? null,
      sendsMessageAgain: turn.sent.includes(message), sendsNotice: turn.sent.includes(NOTICE_TEXT) };
    console.log("OBS finished", JSON.stringify(observed));
    expect(observed).toEqual({ kept: true, notice: null, sendsMessageAgain: true, sendsNotice: false });
  }, 60_000);

  // What must still work: a continuation that starts a new session (here bob's message is also owed, so it cannot keep alice's session) is unchanged.
  it("a fresh continuation is unchanged: it carries the person's messages, and no notice", async () => {
    const issueId = await task();
    const message = `Use the April numbers ${randomUUID().slice(0, 8)}`;
    const owed = [await comment(issueId, alice, message), await comment(issueId, bob, "Also add my note.")];
    const cut = await cutRun({ issueId, owed });
    const next = await continuationOf(cut);
    const context = next.contextSnapshot as Record<string, unknown>;
    const observed = { fresh: context.forceFreshSession === true, notice: context.interruptionNotice ?? null,
      carries: owed.every(id => queuedCommentIdsFromRunContext(context).includes(id)),
      noticeForTurn: await (await notices())?.interruptionNoticeForTurn(db, context, { companyId, resumedSession: true, previousRunId: cut }) ?? null };
    console.log("OBS fresh", JSON.stringify(observed));
    expect(observed).toEqual({ fresh: true, notice: null, carries: true, noticeForTurn: null });
  }, 60_000);

  // What the notice must NOT do: suppress input the kept conversation never received. Each case below ends with the person's message delivered in full.
  it("RED: a cut run whose log holds only generic provider events (the session opened and restored, no turn accepted) gets no notice: the message may not be in the kept session", async () => {
    const issueId = await task();
    const message = `Please publish the March numbers ${randomUUID().slice(0, 8)}`;
    const owed = await comment(issueId, alice, message);
    const cut = await cutRun({ issueId, owed: [owed], events: ["provider.event", "provider.rpc_result", "item.started"] });
    const next = await continuationOf(cut);
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { notice: (next.contextSnapshot as Record<string, unknown>).interruptionNotice ?? null, sendsMessage: turn.sent.includes(message), sendsNotice: turn.sent.includes(NOTICE_TEXT),
      markedDelivered: Object.keys(turn.delivered).includes(owed) };
    console.log("OBS generic-only", JSON.stringify(observed));
    expect(observed).toEqual({ notice: null, sendsMessage: true, sendsNotice: false, markedDelivered: true });
  }, 60_000);

  it("RED: a message steered into the cut turn (acknowledged while queued, never part of its input) is still delivered: no notice", async () => {
    const issueId = await task();
    const first = `Please publish the March numbers ${randomUUID().slice(0, 8)}`, second = `And also the April ones ${randomUUID().slice(0, 8)}`;
    const a = await comment(issueId, alice, first), b = await comment(issueId, alice, second);
    const cut = await cutRun({ issueId, owed: [a], steered: [b], receipt: { state: "executing", toolName: "publish_document", operationId: "publishDocument" } });
    const next = await continuationOf(cut);
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { bothOwed: [a, b].every(id => queuedCommentIdsFromRunContext(next.contextSnapshot).includes(id)),
      sendsSteered: turn.sent.includes(second), sendsNotice: turn.sent.includes(NOTICE_TEXT), steeredMarkedDelivered: Object.keys(turn.delivered).includes(b) };
    console.log("OBS steered", JSON.stringify(observed));
    expect(observed).toEqual({ bothOwed: true, sendsSteered: true, sendsNotice: false, steeredMarkedDelivered: true });
  }, 60_000);

  it("RED: a message edited after the cut turn took it in is delivered as it is now: no notice, the new text sent, the new revision recorded", async () => {
    const issueId = await task();
    const original = `Publish the March numbers ${randomUUID().slice(0, 8)}`, edited = `Publish the April numbers ${randomUUID().slice(0, 8)}`;
    const a = await comment(issueId, alice, original);
    const cut = await cutRun({ issueId, owed: [a], receipt: { state: "executing", toolName: "publish_document", operationId: "publishDocument" } });
    await db.update(issueComments).set({ body: edited, updatedAt: new Date() }).where(eq(issueComments.id, a));
    const next = await continuationOf(cut);
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { sendsEdited: turn.sent.includes(edited), sendsNotice: turn.sent.includes(NOTICE_TEXT), sendsOriginal: turn.sent.includes(original) };
    console.log("OBS edited-before", JSON.stringify(observed));
    expect(observed).toEqual({ sendsEdited: true, sendsNotice: false, sendsOriginal: false });
  }, 60_000);

  it("RED: a message edited between the restore and the turn's dispatch is delivered as it is now: the notice is dropped at dispatch", async () => {
    const issueId = await task();
    const original = `Publish the March numbers ${randomUUID().slice(0, 8)}`, edited = `Publish the April numbers ${randomUUID().slice(0, 8)}`;
    const a = await comment(issueId, alice, original);
    const cut = await cutRun({ issueId, owed: [a], receipt: { state: "executing", toolName: "publish_document", operationId: "publishDocument" } });
    const next = await continuationOf(cut);
    expect((next.contextSnapshot as Record<string, unknown>).interruptionNotice, "the restore recorded a notice").toBeTruthy();
    await db.update(issueComments).set({ body: edited, updatedAt: new Date() }).where(eq(issueComments.id, a));
    const turn = await resumedTurn(next, issueId, cut);
    const observed = { sendsEdited: turn.sent.includes(edited), sendsNotice: turn.sent.includes(NOTICE_TEXT) };
    console.log("OBS edited-after", JSON.stringify(observed));
    expect(observed).toEqual({ sendsEdited: true, sendsNotice: false });
  }, 60_000);

  it("RED: a message added to the queued continuation after the restore is delivered with the rest: the notice is dropped at dispatch", async () => {
    const issueId = await task();
    const first = `Publish the March numbers ${randomUUID().slice(0, 8)}`, later = `Also attach the chart ${randomUUID().slice(0, 8)}`;
    const a = await comment(issueId, alice, first);
    const cut = await cutRun({ issueId, owed: [a], receipt: { state: "executing", toolName: "publish_document", operationId: "publishDocument" } });
    const next = await continuationOf(cut);
    const b = await comment(issueId, alice, later);
    const joined = { ...(next.contextSnapshot as Record<string, unknown>), ...withQueuedCommentIdsInRunContext(next.contextSnapshot as Record<string, unknown>, [a, b]) };
    const turn = await resumedTurn({ ...next, contextSnapshot: joined } as typeof next, issueId, cut);
    const observed = { sendsLater: turn.sent.includes(later), sendsNotice: turn.sent.includes(NOTICE_TEXT) };
    console.log("OBS joined", JSON.stringify(observed));
    expect(observed).toEqual({ sendsLater: true, sendsNotice: false });
  }, 60_000);

  // Required: the notice run itself ends with no reply. The person's message is owed again, never lost: the next continuation
  // (a new session, since the chain's one kept resume is spent) carries it in full.
  it("RED: when the notice run ends with no reply, alice's message is owed again and the next continuation carries it", async () => {
    const issueId = await task();
    const message = `Send the board pack ${randomUUID().slice(0, 8)}`;
    const owed = await comment(issueId, alice, message);
    const cut = await cutRun({ issueId, owed: [owed] });
    const notice = await continuationOf(cut);
    const noticed = (notice.contextSnapshot as Record<string, unknown>).interruptionNotice as { commentIds?: string[] } | undefined;
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() })
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    // The notice run starts, its turn is cut off too, and it ends with no reply.
    await cutRun({ issueId, owed: queuedCommentIdsFromRunContext(notice.contextSnapshot), runId: notice.id });
    await db.update(heartbeatRuns).set({ contextSnapshot: notice.contextSnapshot }).where(eq(heartbeatRuns.id, notice.id));
    const replies = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent")));
    const after = await continuationOf(notice.id);
    const turn = await resumedTurn(after, issueId, notice.id);
    const observed = { noticeCarriedIt: noticed?.commentIds?.includes(owed) === true, replies: replies.length,
      owedAgain: queuedCommentIdsFromRunContext(after.contextSnapshot).includes(owed), messageSentInFull: turn.sent.includes(message) };
    console.log("OBS no-reply", JSON.stringify(observed));
    expect(observed).toEqual({ noticeCarriedIt: true, replies: 0, owedAgain: true, messageSentInFull: true });
  }, 60_000);
});
