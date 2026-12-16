// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream continuation suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agentWakeupRequests, agents, chatConversations, chatEndpoints, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, toolApplications, toolConnections,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { heartbeatService } from "../heartbeat.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("hold-release-keeps-session-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * A native Pi run stopped before it finished leaves a hold (native_continuation_requires_reconciliation). The person's next message releases it and starts the next run.
 * Real Postgres through the real admission path (resumeExecutionWaitComments), NOT end to end: no runner, no provider.
 */
async function heldRun(options: {
  status?: "failed" | "cancelled"; errorCode?: string; resultJson?: Record<string, unknown>; sourceContext?: Record<string, unknown>; turn?: boolean; pointer?: boolean;
  wakeContext?: Record<string, unknown>; chat?: "github"; checkpointTerminal?: Record<string, unknown>; activeTurnId?: string; phase?: string;
} = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceId = randomUUID(), commentId = randomUUID(), sessionId = randomUUID(), actor = "board";
  const scope = { companyId, agentId };
  const started = new Date("2026-09-11T09:00:00Z"), finished = new Date("2026-09-11T10:00:00Z");
  await db.insert(companies).values({ id: companyId, name: "Example", defaultResponsibleUserId: actor, issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ ...scope, id: agentId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", status: "idle",
    adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId, responsibleUserId: actor, status: "in_progress",
    ...(options.status === "cancelled" ? { conversationAgentId: agentId, conversationUserId: actor, conversationState: "active" as const } : {}) });
  await db.insert(heartbeatRuns).values({ ...scope, id: sourceId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: options.status ?? "failed", processPid: 999999999, responsibleUserId: actor,
    errorCode: options.errorCode ?? "adapter_failed", nativeSessionId: sessionId, sessionIdAfter: "provider-session", createdAt: started, startedAt: started, finishedAt: finished,
    resultJson: options.resultJson ?? null, contextSnapshot: { issueId, ...options.sourceContext },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: "40", ...(options.activeTurnId ? { activeTurnId: options.activeTurnId } : {}),
      identity: { companyId, agentId, issueId, runId: sourceId, sessionId }, ...(options.checkpointTerminal ? { terminal: options.checkpointTerminal } : {}) } } });
  if (options.turn !== false) await db.insert(heartbeatRunEvents).values({ ...scope, runId: sourceId, eventType: "turn.started", seq: 1 });
  if (options.pointer !== false) await db.insert(agentTaskSessions).values({ ...scope, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: sourceId });
  // A cancelled run reaches a person's message only as a committed conversation turn: its accepted result is the cancelled terminal state.
  let resultId: string | undefined;
  if (options.status === "cancelled") {
    const contractId = randomUUID();
    resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {}, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, sourceId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceId, completionContractId: contractId, serverFingerprint: resultId,
      schemaStatus: "accepted", canonicalSha256: resultId, resultJson: { terminal: { runTerminalState: "cancelled", reportedWorkDisposition: "needs_review" } } });
  }
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: sourceId, phase: options.phase ?? "terminal_failure", attempt: 1, ...(resultId ? { resultId } : {}),
    ...((options.phase ?? "terminal_failure") === "terminal_failure" ? { failureDetail: { replacementDenied: "uncertain_external_action" } } : {}) });
  await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", fingerprint: sourceId,
    status: "resolved", outcome: "blocked", nextAction: "Automatic recovery stopped.", evidence: { runId: sourceId, originalFailureCode: options.errorCode ?? "adapter_failed",
      automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
  if (options.chat) {
    const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "GitHub", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub", uid: connectionId, transport: "chat_sdk",
      connectionPurpose: "channel", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: options.chat, publicId: endpointId, assignedAgentId: agentId, status: "active" });
    await db.insert(chatConversations).values({ companyId, endpointId, issueId, externalConversationId: "thread", externalLabel: "#work", state: "active" });
  }
  await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: actor, body: "Please continue", createdAt: new Date("2026-09-11T11:00:00Z") });
  return { companyId, agentId, issueId, sourceId, commentId, actor };
}
type Held = Awaited<ReturnType<typeof heldRun>>;

/** The person's message arrives while the hold stands, through the real wake admission (the run stays queued: the only slot is taken). */
async function releasedContext(f: Held, wakeContext: Record<string, unknown> = {}, actor = f.actor) {
  await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
  await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: actor,
    payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId, ...wakeContext } });
  const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
  expect(queued).toHaveLength(1);
  return queued[0]!.contextSnapshot as Record<string, unknown>;
}

const SEALED = { runTerminalState: "cancelled", turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" };
const SYSTEM_CANCEL = { cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Execution stopped without a recorded cancellation request: Native session cancelled", recordedAt: "2026-09-11T09:59:00.000Z" } };

describe("the message release at the real wake admission", () => {
  it("keeps the session, for the person themselves, and records who it was kept for", async () => {
    const f = await heldRun();
    const context = await releasedContext(f);
    expect(context).toMatchObject({ previousRunId: f.sourceId, keptSessionContinuation: true, keptSessionPerson: f.actor });
    expect(context.forceFreshSession).not.toBe(true);
  }, 60_000);

  // Another person's wake never releases the hold at all (the admission requires the message's author to be the sender): nothing is queued, so nothing can keep the session.
  it("queues nothing when ANOTHER person's wake delivers the message", async () => {
    const f = await heldRun();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
    await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "someone-else",
      payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId } });
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toHaveLength(0);
  }, 60_000);

  it("starts a new session when the wake delivers a saved queued message (a queued delivery is never a plain release)", async () => {
    const f = await heldRun();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.actor,
      status: "deferred_issue_execution", updatedAt: new Date(0), payload: { issueId: f.issueId, commentId: f.commentId, executionWait: { reason: "execution_recovery" },
        _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentId: f.commentId, wakeCommentIds: [f.commentId] } } });
    await heartbeatService(db).resumeExecutionWaitComments();
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    const context = queued[0]!.contextSnapshot as Record<string, unknown>;
    expect(context.forceFreshSession).toBe(true);
    expect(context.keptSessionContinuation).not.toBe(true);
  }, 60_000);

  it("queues nothing when the delivered message was written by someone else", async () => {
    const f = await heldRun();
    await db.update(issueComments).set({ authorUserId: "someone-else" }).where(eq(issueComments.id, f.commentId));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
    await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.actor,
      payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId } });
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toHaveLength(0);
  }, 60_000);
});
