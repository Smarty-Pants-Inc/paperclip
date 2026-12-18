import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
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
    fallbackRecord?: boolean; error?: string; coordinatorCode?: string }) {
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
      contextSnapshot: { issueId }, finishedAt: new Date("2026-09-11T10:00:00Z"),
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
      eventType, payload: { prpEvent: { turnId: "turn-1" } } });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, sessionDisplayId: sessionId, lastRunId: sourceRunId });
    // Cancelled by the route's source revalidation, still an effective no-replay hold.
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "uncertain_control_plane_action", fingerprint: sourceRunId, status: "cancelled", outcome: "cancelled",
      nextAction: "Automatic recovery stopped.", resolutionNote: "Recovery action became stale because the source issue was manually moved from blocked to todo.",
      evidence: { runId: sourceRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Please go on.", createdAt: new Date("2026-09-11T11:00:00Z") });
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

  // The live row (SMA-5321's stopped run): the run took the generic adapter_failed code; only its error text names the
  // unproven retirement; its coordinator ended on native_continuation_requires_reconciliation; no fallback record, no
  // provider-work event.
  const LIVE_ERROR = "The previous run's session on this sandbox could not be retired (Boat command result_unconfirmed, evidence=unknown (possibly ran).)";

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
