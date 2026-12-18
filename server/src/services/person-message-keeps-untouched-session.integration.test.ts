import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, agents, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations, chatConversations, chatEndpoints, toolApplications, toolConnections,
  nativeHarnessBackups, nativeRunnerCheckpoints } from "@paperclipai/db";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "./heartbeat.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE } from "./native-runtime/predecessor-retirement.js";

// A person's comment on a blocked task moves it to todo, cancels the recovery action as stale, and wakes the assignee with
// issue_reopened_via_comment. The cancelled action still holds execution (its automatic replay stays blocked), so the
// wake is admitted as the person's explicit continuation of the stopped run. When that run failed before any provider
// turn (it could not retire the previous Runner), the task's saved session is untouched and the message must resume it,
// as the automatic Retry and the system continuations do. A run that did start a turn, or failed for another reason,
// still starts the message in a fresh session.
describe("a person's message after a controller-only failure keeps the task's session", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("person-message-keeps-session-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(input: { errorCode: string; providerTurn?: boolean; providerEvent?: string; personStop?: boolean;
    fallbackRecord?: boolean; error?: string; coordinatorCode?: string; runnerEvent?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
    const commentId = randomUUID(), sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Person message", defaultResponsibleUserId: "board",
      issuePrefix: `P${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native", role: "engineer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    // The state the comment route leaves: the person's comment moved the task blocked -> todo.
    await db.insert(issues).values({ id: issueId, companyId, title: "Deploy", status: "todo", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: input.errorCode, ...(input.error ? { error: input.error } : {}), processPid: 999999999,
      contextSnapshot: { issueId }, finishedAt: new Date(Date.now() - 60_000),
      resultJson: {
        ...(input.fallbackRecord ? { predecessorRetirementFallback: { version: 1, providerWorkStarted: false,
          cause: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, predecessorRunId: randomUUID(), replacedProviderLeaseIds: [] } } : {}),
        // A person's Stop on the run, as the Stop route records it.
        ...(input.personStop ? { cancelledByActorType: "user", cancelledByUserId: "board", executionCancellation: { state: "acknowledged" },
          cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "board" }, reason: "Stopped",
            recordedAt: "2026-09-11T09:59:00Z" } } : {}),
      } });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "terminal_failure", attempt: 3,
      ...(input.coordinatorCode ? { failureCode: input.coordinatorCode } : {}),
      failureDetail: { replacementDenied: "uncertain_control_plane_action" } });
    const eventType = input.providerEvent ?? (input.providerTurn ? "turn.accepted" : null);
    if (eventType) await db.insert(heartbeatRunEvents).values({ companyId, runId: sourceRunId, agentId, seq: 1,
      eventType, sourceEventId: input.runnerEvent ? randomUUID() : null, payload: { prpEvent: { turnId: "turn-1" } } });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, sessionDisplayId: sessionId, lastRunId: sourceRunId });
    // Cancelled by the route's source revalidation, still an effective no-replay hold.
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "uncertain_control_plane_action", fingerprint: sourceRunId, status: "cancelled", outcome: "cancelled",
      nextAction: "Automatic recovery stopped.", resolutionNote: "Recovery action became stale because the source issue was manually moved from blocked to todo.",
      evidence: { runId: sourceRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Please go on." });
    // Occupy the agent's only slot so admission never starts a provider.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, agentId, issueId, sourceRunId, commentId, sessionId };
  }

  async function personMessageWake(f: Awaited<ReturnType<typeof seed>>) {
    const wake = await heartbeatService(db).wakeup(f.agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_reopened_via_comment",
      requestedByActorType: "user", requestedByActorId: "board",
      payload: { issueId: f.issueId, commentId: f.commentId, reopenedFrom: "blocked", mutation: "comment" },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.comment.reopen", wakeReason: "issue_reopened_via_comment", reopenedFrom: "blocked" },
    });
    expect(wake).not.toBeNull();
    return wake!;
  }

  /** The person's comment reaches the new run once, as its own wake comment, and exactly one run took it. */
  async function expectDeliveredOnce(f: Awaited<ReturnType<typeof seed>>, wake: NonNullable<Awaited<ReturnType<typeof personMessageWake>>>) {
    const context = wake.contextSnapshot as Record<string, unknown>;
    expect(context.wakeCommentId).toBe(f.commentId);
    expect(queuedCommentIdsFromRunContext(context).filter(id => id === f.commentId).length).toBeLessThanOrEqual(1);
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(run => run.id !== f.sourceRunId && run.status === "queued");
    expect(runs.map(run => run.id)).toEqual([wake.id]);
    const waits = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${f.commentId}`));
    expect(waits.filter(wait => wait.status === "deferred_issue_execution")).toEqual([]);
  }

  it("resumes the saved session when the stopped run failed on an unproven predecessor retirement before any provider turn", async () => {
    const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, providerTurn: false });
    const wake = await personMessageWake(f);
    // The person's message is still the explicit continuation of the stopped run and carries the comment.
    expect(wake.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId,
      explicitUserContinuation: { previousRunId: f.sourceRunId, commentId: f.commentId } });
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  it("resumes the saved session when the run's fallback record names the retirement while the run took the generic code", async () => {
    const f = await seed({ errorCode: "adapter_failed", fallbackRecord: true });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  // The run took the generic adapter_failed code; only its error text names the
  // unproven retirement; its coordinator ended on native_continuation_requires_reconciliation; no fallback record, no
  // provider-work event.
  const LIVE_ERROR = "The previous run's session on this sandbox could not be retired (Boat command result_unconfirmed, evidence=unknown (possibly ran).)";

  const retirement = { errorCode: "adapter_failed", error: LIVE_ERROR, coordinatorCode: "native_continuation_requires_reconciliation" };

  it.each(["board", "other-operator"])("queued Interrupt by %s delivers the saved comment once but never inherits its session", async clicker => {
    const f = await seed(retirement);
    const { companyId, issueId, agentId, commentId, sourceRunId } = f;
    await db.insert(companyMemberships).values(["board", "other-operator"].map(principalId => ({ companyId,
      principalType: "user", principalId, status: "active", membershipRole: "operator" })));
    await db.update(heartbeatRuns).set({ responsibleUserId: "board" }).where(eq(heartbeatRuns.id, sourceRunId));
    const [saved] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "issue_comment",
      reason: "Follow-up comments arrived during the active run", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: "board", payload: { issueId, commentId,
        _paperclipWakeContext: { commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: clicker, source: "session", companyIds: [companyId],
        memberships: [{ companyId, status: "active", membershipRole: "operator" }], isInstanceAdmin: false };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const url = `/api/issues/${issueId}/queued-comments`;
    const queue = await request(app).get(url).expect(200);
    expect(queue.body.queueId).toBe(saved.id);
    await request(app).post(`${url}/interrupt`).send({ queueId: saved.id, revision: queue.body.revision, targetRunId: null }).expect(200);
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved.id));
    expect(receipt).toMatchObject({ status: "coalesced", payload: { queuedCommentInterrupt: { actorId: clicker } } });
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, receipt.runId!));
    expect(next.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: sourceRunId,
      queuedCommentInterruptId: saved.id, commentId });
    await expectDeliveredOnce(f, next);
    expect(next.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next.sessionIdBefore).toBeNull();
  });

  async function connect({ companyId, issueId, agentId }: Awaited<ReturnType<typeof seed>>) {
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Slack", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app.id,
      name: "Slack", uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection.id,
      provider: "slack", publicId: randomUUID(), assignedAgentId: agentId, status: "active" }).returning();
    await db.insert(chatConversations).values({ companyId, endpointId: endpoint.id, issueId,
      externalConversationId: "channel", externalThreadId: randomUUID(), externalLabel: "#team", state: "waiting" });
  }

  // No accepted turn accompanies these events. Check each one alone, including a Runner event not known to the server.
  it.each(["item.delta", "item.failed", "semantic_tool.input", "semantic_tool.result", "semantic_tool.reconciled",
    "tool.execution.progressed", "usage.reported", "turn.interrupted", "turn.cancelled", "runtime_request.created",
    "runtime_request.resolved", "runtime_request.expired", "runtime_request.cancelled", "session.reconciled", "session.failed",
    "session.starting", "session.resuming", "session.closed", "session.capabilities.updated", "context.compacted",
    "mcp_app.discovered", "mcp_app.resource.resolved", "mcp_app.initializing", "mcp_app.ready", "mcp_app.tool_input",
    "mcp_app.tool_result", "mcp_app.action.requested", "mcp_app.action.resolved", "mcp_app.host_context.changed",
    "mcp_app.failed", "mcp_app.teardown", "future.runner.work"])("starts fresh on a lone Runner %s", async providerEvent => {
    const f = await seed({ ...retirement, providerEvent, runnerEvent: true });
    const wake = await personMessageWake(f);
    await expectDeliveredOnce(f, wake);
    expect(wake.contextSnapshot?.forceFreshSession).toBe(true);
    expect(wake.sessionIdBefore).toBeNull();
  });

  it.each(["work started", "session after", "controller journal", "owned checkpoint", "backup upload", "external chat", "retirement Retry Stop"])(
    "starts fresh without events when the source has %s", async evidence => {
      const f = await seed(retirement);
      const { companyId, issueId, sourceRunId: runId, sessionId } = f;
      if (evidence === "external chat") await connect(f);
      if (evidence === "retirement Retry Stop") await db.update(heartbeatRuns).set({ resultJson: {
        retirementRetryStop: { requestedAt: new Date(Date.now() - 90_000).toISOString(), userId: "board" } } }).where(eq(heartbeatRuns.id, runId));
      if (evidence === "work started") await db.update(heartbeatRuns).set({ resultJson: { executionRecovery: { providerWorkStarted: true } } })
        .where(eq(heartbeatRuns.id, runId));
      if (evidence === "session after") await db.update(heartbeatRuns).set({ sessionIdAfter: sessionId }).where(eq(heartbeatRuns.id, runId));
      if (evidence === "controller journal") await db.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId, part: "header", material: {} });
      if (evidence === "owned checkpoint") await db.update(heartbeatRuns).set({ runnerProfileJson: {
        sessionCheckpoint: { identity: { runId, sessionId }, providerSessionId: sessionId } } }).where(eq(heartbeatRuns.id, runId));
      if (evidence === "backup upload") await db.insert(nativeHarnessBackups).values({ companyId, issueId, runId,
        scopeDigest: randomUUID(), manifestSha256: randomUUID(), reference: {}, status: "current" });
      const wake = await personMessageWake(f);
      await expectDeliveredOnce(f, wake);
      expect(wake.contextSnapshot?.forceFreshSession).toBe(true);
      expect(wake.sessionIdBefore).toBeNull();
    });

  for (const order of ["saved_input", "recorded"] as const) {
    it.each(["untouched", "session.resumed", "external chat", "retirement Retry Stop", "late binding", "late Stop", "late session.resumed"])(
      `${order}: the person's message checks the source and chat binding (%s)`, async evidence => {
        const f = await seed({ ...retirement, providerEvent: evidence === "session.resumed" ? evidence : undefined });
        const { companyId, agentId, issueId, sourceRunId: runId, commentId } = f;
        await db.update(heartbeatRuns).set({ processPid: null, issueId, nativePhase: "terminal_failure",
          ...(evidence === "retirement Retry Stop" ? { resultJson: {
            retirementRetryStop: { requestedAt: new Date(Date.now() - 90_000).toISOString(), userId: "board" } } } : {}) })
          .where(eq(heartbeatRuns.id, runId));
        await db.update(issueRecoveryActions).set({ status: "active", outcome: null, ownerType: "system", returnOwnerAgentId: agentId,
          cause: retirement.coordinatorCode, evidence: { runId, originalFailureCode: retirement.coordinatorCode } })
          .where(eq(issueRecoveryActions.sourceIssueId, issueId));
        if (evidence === "external chat") await connect(f);
        if (order === "saved_input") await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
          reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "board",
          payload: { issueId, commentId, _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_commented",
            source: "issue.comment", wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
        expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
          .toMatchObject({ kind: "continued", delivery: order });
        if (evidence === "late binding") await connect(f);
        if (evidence === "late Stop") await db.update(heartbeatRuns).set({ resultJson: {
          cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "board" }, reason: "Stopped",
            recordedAt: new Date(Date.now() - 90_000).toISOString() } } }).where(eq(heartbeatRuns.id, runId));
        if (evidence === "late session.resumed") await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1,
          eventType: "session.resumed" });
        if (order === "recorded") await personMessageWake(f);
        else await heartbeatService(db).resumeQueuedRuns();
        const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
          sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${runId}`));
        // Stop takes precedence over promotion of an already saved message. Never launch it around that hold.
        if (order === "saved_input" && evidence === "late Stop") {
          expect(next).toBeUndefined();
          expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
            eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")))).toHaveLength(0);
          return;
        }
        expect(next?.contextSnapshot).toMatchObject(order === "recorded" ? { retryOfRunId: runId } : { savedInputFreshContinuation: { sourceRunId: runId } });
        await expectDeliveredOnce(f, next);
        expect(next.contextSnapshot?.forceFreshSession === true).toBe(evidence !== "untouched");
        const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
        expect((hold.evidence.freshContinuation as { session?: string }).session === "kept").toBe(evidence === "untouched" || evidence.startsWith("late "));
      });
  }

  it("resumes the saved session for the live row: generic adapter_failed whose error text names the unproven retirement", async () => {
    const f = await seed({ errorCode: "adapter_failed", error: LIVE_ERROR, coordinatorCode: "native_continuation_requires_reconciliation" });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId, explicitUserContinuation: { commentId: f.commentId } });
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  it("starts fresh for the live row when the run did start a provider turn", async () => {
    const f = await seed({ errorCode: "adapter_failed", error: LIVE_ERROR, coordinatorCode: "native_continuation_requires_reconciliation", providerEvent: "turn.accepted" });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);

  it("starts fresh for the live row after a person's Stop", async () => {
    const f = await seed({ errorCode: "adapter_failed", error: LIVE_ERROR, coordinatorCode: "native_continuation_requires_reconciliation", personStop: true });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);

  it("starts fresh for a generic adapter failure with another error text", async () => {
    const f = await seed({ errorCode: "adapter_failed", error: "Sandbox provider rejected the request (quota)", coordinatorCode: "native_continuation_requires_reconciliation" });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);

  it("starts fresh for a generic adapter failure that names no retirement", async () => {
    const f = await seed({ errorCode: "adapter_failed" });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(wake.sessionIdBefore).toBeNull();
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  it("starts fresh after a person's Stop on the stopped run, whatever its failure code", async () => {
    const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, personStop: true });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
    expect(wake.sessionIdBefore).toBeNull();
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  // ANY provider-work event on the stopped run proves its session was touched: a turn, a tool or item, a session or harness
  // opening, a provider call. The attempt outcome alone counts only accepted turns, so the event proof must hold on its own.
  it.each(["turn.accepted", "turn.started", "tool.execution.completed", "item.completed", "tool.execution.started", "item.started",
    "session.started", "session.resumed", "harness.ready", "provider.event", "turn.failed"])(
    "starts fresh when the stopped run left a %s event", async providerEvent => {
      const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, providerEvent });
      const wake = await personMessageWake(f);
      expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
      expect(wake.sessionIdBefore).toBeNull();
      await expectDeliveredOnce(f, wake);
    }, 60_000);

  it("resumes the saved session after a controller lease was lost before any provider turn", async () => {
    const f = await seed({ errorCode: "controller_lease_lost", providerTurn: false });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
    await expectDeliveredOnce(f, wake);
  }, 60_000);

  it("starts fresh when the stopped run had started a provider turn", async () => {
    const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, providerTurn: true });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);

  it("starts fresh when the stopped run failed for a reason that is not a controller-only failure", async () => {
    const f = await seed({ errorCode: "native_provider_failed", providerTurn: false });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);
});
