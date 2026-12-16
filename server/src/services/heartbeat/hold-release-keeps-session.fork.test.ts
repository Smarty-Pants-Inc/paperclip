// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream continuation suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agents, chatConversations, chatEndpoints, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, toolApplications, toolConnections,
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
async function releasedContext(f: Held, wakeContext: Record<string, unknown> = {}) {
  await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
  await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.actor,
    payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId, ...wakeContext } });
  const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
  expect(queued).toHaveLength(1);
  return queued[0]!.contextSnapshot as Record<string, unknown>;
}

const SEALED = { runTerminalState: "cancelled", turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" };
const SYSTEM_CANCEL = { cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Execution stopped without a recorded cancellation request: Native session cancelled", recordedAt: "2026-09-11T09:59:00.000Z" } };

describe("a person's message that releases a run-stopped hold", () => {
  it("keeps the task's Pi session after a failed run that owns its own saved session", async () => {
    const f = await heldRun();
    const context = await releasedContext(f);
    expect(context).toMatchObject({ previousRunId: f.sourceId, keptSessionContinuation: true });
    expect(context.forceFreshSession).not.toBe(true);
  }, 60_000);

  it("starts a new session when the chain's one resume was already spent by a run that took a turn", async () => {
    const f = await heldRun({ sourceContext: { keptSessionContinuation: true } });
    const context = await releasedContext(f);
    expect(context).toMatchObject({ previousRunId: f.sourceId, forceFreshSession: true });
    expect(context.keptSessionContinuation).not.toBe(true);
  }, 60_000);

  it.each(["native_event_replay_conflict", "native_checkpoint_resume_refused", "native_provider_state_incompatible", "native_provider_terminal_failed"])(
    "starts a new session after %s, a run whose session cannot continue", async errorCode => {
      const context = await releasedContext(await heldRun({ errorCode }));
      expect(context.forceFreshSession).toBe(true);
    }, 60_000);

  it("starts a new session when the run's exact resume was refused", async () => {
    const context = await releasedContext(await heldRun({ resultJson: { nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } } }));
    expect(context.forceFreshSession).toBe(true);
  }, 60_000);

  // Three in four of the restarts after a hold are on tasks bound to a GitHub chat: the person's own message continues the conversation the chat already continues.
  it("keeps the session on a task bound to an external chat when the held run's own responsible person releases it", async () => {
    const context = await releasedContext(await heldRun({ chat: "github" }));
    expect(context).toMatchObject({ keptSessionContinuation: true });
    expect(context.forceFreshSession).not.toBe(true);
  }, 60_000);

  // A different person's message continues a chat-bound task as before: a new session.
  it("starts a new session on a task bound to an external chat when ANOTHER person releases it", async () => {
    const f = await heldRun({ chat: "github" });
    await db.update(heartbeatRuns).set({ responsibleUserId: "someone-else" }).where(eq(heartbeatRuns.id, f.sourceId));
    const context = await releasedContext(f);
    expect(context.forceFreshSession).toBe(true);
    expect(context.keptSessionContinuation).not.toBe(true);
  }, 60_000);

  it("starts a new session when the saved session no longer names the run", async () => {
    const context = await releasedContext(await heldRun({ pointer: false }));
    expect(context.forceFreshSession).toBe(true);
  }, 60_000);

  it("starts a new session when the message itself asks for one", async () => {
    const f = await heldRun();
    const context = await releasedContext(f, { forceFreshSession: true });
    expect(context.forceFreshSession).toBe(true);
    expect(context.keptSessionContinuation).not.toBe(true);
  }, 60_000);

  // The Stop contract: a person's Stop is the person's direction. Their next message continues as before this change (a new session), never as a restored run.
  // The run is otherwise as sealed as the cancelled run below: only the person's Stop makes it fresh.
  it("leaves a person's own Stop as it was: a new session", async () => {
    const f = await heldRun({ status: "cancelled", errorCode: "cancelled", phase: "committed", checkpointTerminal: SEALED,
      resultJson: { cancellation: { source: "operator", expected: true, initiator: { type: "user" }, reason: "Stopped", recordedAt: "2026-09-11T09:59:00.000Z" } } });
    const context = await releasedContext(f);
    expect(context).toMatchObject({ previousRunId: f.sourceId, forceFreshSession: true });
  }, 60_000);

  describe("a run the system cancelled that nobody asked to stop", () => {
    const sealed = { status: "cancelled" as const, errorCode: "cancelled", phase: "committed", checkpointTerminal: SEALED, resultJson: SYSTEM_CANCEL };
    it("keeps the session when its turn was sealed", async () => {
      const f = await heldRun(sealed);
      const context = await releasedContext(f);
      expect(context).toMatchObject({ previousRunId: f.sourceId, keptSessionContinuation: true });
      expect(context.forceFreshSession).not.toBe(true);
    }, 60_000);

    it("starts a new session while a turn was still in flight", async () => {
      const context = await releasedContext(await heldRun({ ...sealed, activeTurnId: "turn-1" }));
      expect(context.forceFreshSession).toBe(true);
    }, 60_000);

    it("starts a new session when its coordinator did not commit", async () => {
      const context = await releasedContext(await heldRun({ ...sealed, phase: "terminal_failure" }));
      expect(context.forceFreshSession).toBe(true);
    }, 60_000);

    it("starts a new session when the cancellation was the provider's expected end of the session or has no record", async () => {
      expect((await releasedContext(await heldRun({ ...sealed, resultJson: { cancellation: { ...SYSTEM_CANCEL.cancellation, expected: true } } }))).forceFreshSession).toBe(true);
      expect((await releasedContext(await heldRun({ ...sealed, resultJson: {} }))).forceFreshSession).toBe(true);
    }, 60_000);

    it("starts a new session when its exact resume was refused", async () => {
      const context = await releasedContext(await heldRun({ ...sealed, resultJson: { ...SYSTEM_CANCEL, nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } } }));
      expect(context.forceFreshSession).toBe(true);
    }, 60_000);
  });
});
