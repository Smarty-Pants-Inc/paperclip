// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream continuation suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agents, chatConversations, chatEndpoints, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, runIdentityContexts, toolApplications, toolConnections,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { heartbeatService } from "../heartbeat.js";
import { holdReleaseKeepsSession, restoreKeepsSession } from "./hold-release-keeps-session.js";
import { retryKeepsSession } from "./retry-keeps-session.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("hold-release-keeps-session-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * A native Pi run stopped before it finished leaves a hold (native_continuation_requires_reconciliation). The person's next message releases it and starts the next run.
 * Real Postgres. Each case reads the decision itself and the context the real admission path (heartbeatService.wakeup) writes. NOT end to end: no runner, no provider.
 */
async function heldRun(options: {
  status?: "failed" | "cancelled"; errorCode?: string; resultJson?: Record<string, unknown>; sourceContext?: Record<string, unknown>; turn?: boolean; pointer?: boolean;
  chat?: "github"; checkpointTerminal?: Record<string, unknown>; activeTurnId?: string | null; phase?: string; responsibleUserId?: string;
} = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceId = randomUUID(), commentId = randomUUID(), sessionId = randomUUID(), actor = "board";
  const scope = { companyId, agentId };
  const started = new Date("2026-09-11T09:00:00Z"), finished = new Date("2026-09-11T10:00:00Z");
  await db.insert(companies).values({ id: companyId, name: "Example", defaultResponsibleUserId: actor, issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ ...scope, id: agentId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", status: "idle",
    adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId, responsibleUserId: actor, status: "in_progress",
    ...(options.status === "cancelled" ? { conversationAgentId: agentId, conversationUserId: actor, conversationState: "active" as const } : {}) });
  await db.insert(heartbeatRuns).values({ ...scope, id: sourceId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: options.status ?? "failed", processPid: 999999999,
    responsibleUserId: options.responsibleUserId ?? actor,
    errorCode: options.errorCode ?? "adapter_failed", nativeSessionId: sessionId, sessionIdAfter: "provider-session", createdAt: started, startedAt: started, finishedAt: finished,
    resultJson: options.resultJson ?? null, contextSnapshot: { issueId, ...options.sourceContext },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: "40",
      ...(options.activeTurnId !== undefined ? { activeTurnId: options.activeTurnId } : {}),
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
  return { companyId, agentId, issueId, sourceId, commentId, sessionId, actor };
}
type Held = Awaited<ReturnType<typeof heldRun>>;

/** The decision for the person's message, read before admission (it only reads). */
const decides = (f: Held) => holdReleaseKeepsSession(db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
  sourceRunId: f.sourceId, releasedByPerson: f.actor });

/** The person's message arrives while the hold stands, through the real wake admission (the run stays queued: the only slot is taken). */
async function releasedContext(f: Held, wakeContext: Record<string, unknown> = {}) {
  await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
  await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.actor,
    payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId, ...wakeContext } });
  const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
  expect(queued).toHaveLength(1);
  return queued[0]!.contextSnapshot as Record<string, unknown>;
}

/** The decision and the admitted context agree: kept, or a new session. */
async function expectKept(f: Held, kept: boolean) {
  expect(await decides(f)).toBe(kept);
  const context = await releasedContext(f);
  expect(context.previousRunId).toBe(f.sourceId);
  if (kept) {
    expect(context.keptSessionContinuation).toBe(true);
    expect(context.forceFreshSession).not.toBe(true);
  } else {
    expect(context.forceFreshSession).toBe(true);
    expect(context.keptSessionContinuation).not.toBe(true);
  }
}

const SEALED = { runTerminalState: "cancelled", turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" };
const SYSTEM_CANCEL = { cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Execution stopped without a recorded cancellation request: Native session cancelled", recordedAt: "2026-09-11T09:59:00.000Z" } };
const PERSON_STOP = { cancellation: { source: "operator", expected: true, initiator: { type: "user" }, reason: "Stopped", recordedAt: "2026-09-11T09:59:00.000Z" } };
const sealed = { status: "cancelled" as const, errorCode: "cancelled", phase: "committed", checkpointTerminal: SEALED, activeTurnId: null, resultJson: SYSTEM_CANCEL };

describe("a person's message that releases a run-stopped hold", () => {
  it("keeps the task's Pi session after a failed run that owns its own saved session", async () => {
    await expectKept(await heldRun(), true);
  }, 60_000);

  it("starts a new session when the chain's one resume was already spent by a run that took a turn", async () => {
    await expectKept(await heldRun({ sourceContext: { keptSessionContinuation: true } }), false);
  }, 60_000);

  it.each(["native_event_replay_conflict", "native_checkpoint_resume_refused", "native_provider_state_incompatible", "native_provider_terminal_failed"])(
    "starts a new session after %s, a run whose session cannot continue", async errorCode => {
      await expectKept(await heldRun({ errorCode }), false);
    }, 60_000);

  it("starts a new session when the run's exact resume was refused", async () => {
    await expectKept(await heldRun({ resultJson: { nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } } }), false);
  }, 60_000);

  // Finding 1: the chat path trusted the user id on the wake. A task bound to an external chat is refused by the shared rule, whoever writes.
  it("starts a new session on a task bound to an external chat, even when the held run's own person releases it", async () => {
    await expectKept(await heldRun({ chat: "github" }), false);
  }, 60_000);

  it("starts a new session on a task bound to an external chat when another person releases it", async () => {
    await expectKept(await heldRun({ chat: "github", responsibleUserId: "someone-else" }), false);
  }, 60_000);

  // Finding 3: only the held run's own person keeps it.
  it("starts a new session when the message is not from the held run's own person", async () => {
    await expectKept(await heldRun({ responsibleUserId: "someone-else" }), false);
  }, 60_000);

  it("starts a new session when the saved session no longer names the run", async () => {
    await expectKept(await heldRun({ pointer: false }), false);
  }, 60_000);

  it("starts a new session when the message itself asks for one", async () => {
    const context = await releasedContext(await heldRun(), { forceFreshSession: true });
    expect(context.forceFreshSession).toBe(true);
    expect(context.keptSessionContinuation).not.toBe(true);
  }, 60_000);

  // The Stop contract: a person's Stop is the person's direction. Their next message continues as before this change (a new session), never as a restored run.
  it("leaves a person's own Stop as it was: a new session", async () => {
    await expectKept(await heldRun({ ...sealed, resultJson: PERSON_STOP }), false);
  }, 60_000);

  // Finding 2: Stop or pause evidence is read before the status is. A Stop whose transport failed closed settles as `failed`, and a pause records a system cancel.
  describe("a Stop or a pause, whatever the run settled as", () => {
    it.each([
      ["a person's Stop on a run that settled as failed", { personStop: { requestedAt: "2026-09-11T09:58:00.000Z" } }],
      ["a held Stop on a run that settled as failed", { personStopHeld: true }],
      ["a cancel recorded on a run that settled as failed", { cancelledByUserId: "board", cancelledByActorType: "user" }],
    ])("starts a new session after %s", async (_label, resultJson) => {
      await expectKept(await heldRun({ resultJson }), false);
    }, 60_000);

    it.each([
      ["a turn pause", { pauseTurnStop: { requestedAt: "2026-09-11T09:58:00.000Z" } }],
      ["a tree hold", { treeHoldTurnStop: { requestedAt: "2026-09-11T09:58:00.000Z" } }],
    ])("starts a new session after %s recorded on a sealed system cancel", async (_label, stop) => {
      await expectKept(await heldRun({ ...sealed, resultJson: { ...SYSTEM_CANCEL, ...stop } }), false);
    }, 60_000);

    it("starts a new session when the run whose session a resume loads was stopped by a person", async () => {
      // The held run is a kept continuation (the chain's second hop) that did no provider work: its saved session is an earlier run's, the one a person stopped.
      const f = await heldRun({ turn: false, pointer: false, sourceContext: { keptSessionContinuation: true } });
      const ownerId = randomUUID(), earlier = new Date("2026-09-11T08:00:00Z");
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, id: ownerId, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native",
        driverKind: "pi_rpc", status: "cancelled", responsibleUserId: f.actor, errorCode: "cancelled", nativeSessionId: f.sessionId, sessionIdAfter: "provider-session",
        createdAt: earlier, startedAt: earlier, finishedAt: new Date("2026-09-11T08:30:00Z"), contextSnapshot: { issueId: f.issueId },
        resultJson: { ...PERSON_STOP, personStop: { requestedAt: "2026-09-11T08:29:00.000Z" } },
        runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId: f.sessionId, providerSessionId: "provider-session", cursor: "40",
          activeTurnId: null, identity: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: ownerId, sessionId: f.sessionId } } } });
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
      // The follow-up inherited the owner's checkpoint as it was and never reached the provider.
      await db.update(heartbeatRuns).set({ sessionIdAfter: null, processPid: null, runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc",
        sessionId: f.sessionId, providerSessionId: "provider-session", cursor: "40", identity: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: ownerId,
          sessionId: f.sessionId } } } }).where(eq(heartbeatRuns.id, f.sourceId));
      await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionParamsJson: { sessionId: f.sessionId }, lastRunId: ownerId });
      expect(await decides(f)).toBe(false);
      // Admission does not queue this message at once (the person's stopped run holds it); whatever it queues is never a kept continuation.
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });
      await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: f.actor, payload: { issueId: f.issueId, commentId: f.commentId }, contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId } });
      const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
      expect(queued.filter(run => (run.contextSnapshot as Record<string, unknown> | null)?.keptSessionContinuation === true)).toEqual([]);
    }, 60_000);
  });

  describe("a run the system cancelled that nobody asked to stop", () => {
    it("keeps the session when its turn was sealed", async () => {
      await expectKept(await heldRun(sealed), true);
    }, 60_000);

    it("starts a new session while a turn was still in flight", async () => {
      await expectKept(await heldRun({ ...sealed, activeTurnId: "turn-1" }), false);
    }, 60_000);

    it("starts a new session when its checkpoint does not say the turn settled", async () => {
      await expectKept(await heldRun({ ...sealed, activeTurnId: undefined }), false);
    }, 60_000);

    it("starts a new session when its coordinator did not commit", async () => {
      await expectKept(await heldRun({ ...sealed, phase: "terminal_failure" }), false);
    }, 60_000);

    it("starts a new session when the cancellation was the provider's expected end of the session or has no record", async () => {
      await expectKept(await heldRun({ ...sealed, resultJson: { cancellation: { ...SYSTEM_CANCEL.cancellation, expected: true } } }), false);
      await expectKept(await heldRun({ ...sealed, resultJson: {} }), false);
    }, 60_000);

    it("starts a new session when its exact resume was refused", async () => {
      await expectKept(await heldRun({ ...sealed, resultJson: { ...SYSTEM_CANCEL, nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } } }), false);
    }, 60_000);

    // Finding 3: a person's Task Retry is not changed by this path. Only a message's release accepts a stopped source.
    it("leaves a Task Retry of the same run as it was: the keep rule does not take a cancelled run", async () => {
      const f = await heldRun(sealed);
      expect(await retryKeepsSession(db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, adapterType: "paperclip_runner",
        sourceRunId: f.sourceId })).toBe(false);
    }, 60_000);
  });
  // Round 3 (both readers of round 2): another person's text or session never enters the kept conversation.
  describe("only the releasing person's own conversation and text", () => {
    const decide = (f: Held, extra: Partial<Parameters<typeof holdReleaseKeepsSession>[1]> = {}) => holdReleaseKeepsSession(db, {
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, sourceRunId: f.sourceId, releasedByPerson: f.actor, ...extra });

    it("starts a new session when a message it delivers was written by another person (a queued Send)", async () => {
      const f = await heldRun();
      expect({ own: await decide(f, { deliveredAuthors: [f.actor] }), mixed: await decide(f, { deliveredAuthors: [f.actor, "someone-else"] }),
        unreadable: await decide(f, { deliveredAuthors: [] }), queuedWithoutAuthors: await decide(f, { queuedSend: true }),
        queuedOwn: await decide(f, { queuedSend: true, deliveredAuthors: [f.actor] }) })
        .toEqual({ own: true, mixed: false, unreadable: false, queuedWithoutAuthors: false, queuedOwn: true });
    }, 60_000);

    it("starts a new session when another person steered the held run", async () => {
      const f = await heldRun();
      await db.insert(runIdentityContexts).values([
        { companyId: f.companyId, runId: f.sourceId, revision: 1, responsibleUserId: f.actor, cause: "wake", correlationId: randomUUID() },
        { companyId: f.companyId, runId: f.sourceId, revision: 2, responsibleUserId: "someone-else", cause: "steer", correlationId: randomUUID() },
      ]);
      expect(await decide(f)).toBe(false);
    }, 60_000);

    it("starts a new session when the run whose session a resume loads was another person's", async () => {
      // A kept continuation that did no provider work: its saved session is an earlier run's, someone else's.
      const f = await heldRun({ turn: false, pointer: false, sourceContext: { keptSessionContinuation: true } });
      const ownerId = randomUUID(), earlier = new Date("2026-09-11T08:00:00Z");
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, id: ownerId, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native",
        driverKind: "pi_rpc", status: "succeeded", responsibleUserId: "someone-else", nativeSessionId: f.sessionId, sessionIdAfter: "provider-session",
        createdAt: earlier, startedAt: earlier, finishedAt: new Date("2026-09-11T08:30:00Z"), contextSnapshot: { issueId: f.issueId },
        runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId: f.sessionId, providerSessionId: "provider-session", cursor: "40",
          activeTurnId: null, identity: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: ownerId, sessionId: f.sessionId } } } });
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
      await db.update(heartbeatRuns).set({ sessionIdAfter: null, processPid: null, runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc",
        sessionId: f.sessionId, providerSessionId: "provider-session", cursor: "40", identity: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: ownerId,
          sessionId: f.sessionId } } } }).where(eq(heartbeatRuns.id, f.sourceId));
      await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionParamsJson: { sessionId: f.sessionId }, lastRunId: ownerId });
      expect(await decide(f)).toBe(false);
    }, 60_000);
  });

  // A person's authorised Restore of a held sealed cancel keeps the session, with the same checks.
  describe("a person's Restore of a held stopped run", () => {
    const restore = (f: Held, restoredByPerson: string | undefined, deliveredAuthors?: string[]) => restoreKeepsSession(db, {
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, sourceRunId: f.sourceId, restoredByPerson, ...(deliveredAuthors ? { deliveredAuthors } : {}) });

    it("keeps the session of a sealed system cancel for its own person, and of a failed run", async () => {
      expect({ sealed: await restore(await heldRun(sealed), "board"), failed: await restore(await heldRun(), "board") }).toEqual({ sealed: true, failed: true });
    }, 60_000);

    it("starts a new session for another person, after a Stop, or with another person's owed message", async () => {
      expect({
        other: await restore(await heldRun(sealed), "someone-else"),
        stopped: await restore(await heldRun({ ...sealed, resultJson: { ...SYSTEM_CANCEL, pauseTurnStop: { requestedAt: "2026-09-11T09:58:00.000Z" } } }), "board"),
        owedByOther: await restore(await heldRun(sealed), "board", ["board", "someone-else"]),
      }).toEqual({ other: false, stopped: false, owedByOther: false });
    }, 60_000);

    it("a Restore the system resolved keeps only the held run's own person's conversation", async () => {
      const steered = await heldRun(sealed);
      await db.insert(runIdentityContexts).values({ companyId: steered.companyId, runId: steered.sourceId, revision: 1, responsibleUserId: "someone-else",
        cause: "steer", correlationId: randomUUID() });
      expect({
        own: await restore(await heldRun(sealed), undefined),
        steered: await restore(steered, undefined),
        owedByOther: await restore(await heldRun(sealed), undefined, ["board", "someone-else"]),
      }).toEqual({ own: true, steered: false, owedByOther: false });
    }, 60_000);
  });
});
