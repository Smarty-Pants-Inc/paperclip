// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream restart-retry suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agentTaskSessions, agents, agentWakeupRequests, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { heartbeatService } from "../heartbeat.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { continuationKeepsSession } from "../native-runtime/retry-keeps-session.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("restart-retry-keeps-session-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * A remote runner killed before the follow-up's turn started (the run failed with a reattachment loss) leaves the session of the earlier turns intact in the
 * checkpoint the follow-up inherited. The restart lane's automatic Retry of that follow-up must keep that session, not start a new one.
 */
async function lostFollowUp(options: { stamp?: boolean; driverKind?: string | null; checkpointRun?: "earlier" | "source"; earlierFailedWith?: string; pointerOn?: "earlier" | "source" } = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), actor = "local-board";
  const earlier = randomUUID(), source = randomUUID(), wakeId = randomUUID(), comment = randomUUID(), sessionId = randomUUID();
  const at = new Date(Date.now() - 30_000);
  const scope = { companyId, agentId };
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "paperclip_runner", status: "running",
    adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId, responsibleUserId: actor, status: "in_progress" });
  await db.insert(issueComments).values({ companyId, issueId, id: comment, authorType: "user", authorUserId: actor, body: "Follow-up question", createdAt: at, updatedAt: at });
  // The earlier turns: a settled run whose checkpoint the follow-up inherited, and the task's saved session pointing at it.
  await db.insert(heartbeatRuns).values({ ...scope, id: earlier, issueId, nativeIssueId: issueId, runtimeMode: "native", status: options.earlierFailedWith ? "failed" : "succeeded", driverKind: "pi_rpc",
    nativeSessionId: sessionId, ...(options.earlierFailedWith ? { errorCode: options.earlierFailedWith } : {}), createdAt: new Date(at.getTime() - 700_000), startedAt: new Date(at.getTime() - 600_000), finishedAt: new Date(at.getTime() - 300_000),
    contextSnapshot: { issueId },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: null,
      identity: { companyId, agentId, issueId, runId: earlier, sessionId } } } });
  // The refused earlier run took a turn (provider progress): the selector must treat it as the checkpoint's owner, not skip it.
  if (options.earlierFailedWith) await db.insert(heartbeatRunEvents).values({ ...scope, runId: earlier, eventType: "turn.started", seq: 1 });
  await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: earlier });
  await db.insert(agentWakeupRequests).values({ ...scope, id: wakeId, source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: actor,
    status: "failed", runId: source, reason: "issue_commented", payload: withQueuedCommentIdsInWakePayload({ issueId }, [comment]) });
  await db.insert(heartbeatRuns).values({ ...scope, id: source, issueId, nativeIssueId: issueId, wakeupRequestId: wakeId, runtimeMode: "native", status: "failed",
    driverKind: options.driverKind === undefined ? "pi_rpc" : options.driverKind, nativeSessionId: sessionId, errorCode: "native_session_interrupted",
    error: "runner_remote_process_identity_unavailable", startedAt: at, finishedAt: new Date(), createdAt: at,
    resultJson: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", runnerSettled: true, runnerLifecycle: "ready" } },
    contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentIds: [comment], wakeCommentId: comment, ...(options.stamp ? { keptSessionContinuation: true } : {}) },
    // Paperclip rebinds the checkpoint to the follow-up (identity.runId = the follow-up, cursor null) while the saved pointer still names the earlier run;
    // an older shape carries the earlier run's identity as inherited.
    runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: null, identity: { companyId, agentId, issueId, runId: options.checkpointRun === "earlier" ? earlier : source, sessionId } } } });
  if (options.pointerOn === "source") await db.update(agentTaskSessions).set({ lastRunId: source }).where(eq(agentTaskSessions.taskKey, issueId));
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: source, phase: "terminal_failure", attempt: 1,
    failureCode: "native_session_interrupted", failureDetail: { message: "runner_remote_process_identity_unavailable", recoverable: false } });
  const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: source, provider: "boat", providerLeaseId: randomUUID() };
  await db.insert(environmentLeases).values({ ...lease, status: "expired", cleanupStatus: "success", releasedAt: new Date(),
    metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
  // Occupy the only execution slot on other work so the Retry's run stays queued for inspection.
  await db.insert(heartbeatRuns).values({ ...scope, status: "running", startedAt: at });
  return { companyId, source, issueId };
}

async function retriedContext(f: { companyId: string; source: string }) {
  const retry = await requestInterruptedNativeTurnRetry(db, f.source);
  if (!retry.requested) throw new Error(retry.reason);
  await heartbeatService(db).resumeTaskRetry(f.companyId, retry.requestId);
  const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
  expect(queued).toHaveLength(1);
  return queued[0]!.contextSnapshot as Record<string, unknown>;
}

// The restart lane's automatic Retry is the release base's own: every automatic Retry starts a new session. (The keep applies to a stamped continuation only.)
it.each(["source", "earlier"] as const)("the restart lane's automatic Retry of a follow-up killed before its turn still starts a new session, as before (checkpoint bound to the %s run)", async checkpointRun => {
  const context = await retriedContext(await lostFollowUp({ checkpointRun }));
  expect(context.taskRetryRequestId).toEqual(expect.any(String));
  expect(context.forceFreshSession).toBe(true);
}, 60_000);

it("a run that is not a Pi run still retries in a fresh session", async () => {
  const context = await retriedContext(await lostFollowUp({ driverKind: "codex" }));
  expect(context.forceFreshSession).toBe(true);
}, 60_000);

// The checkpoint's real owner (the run Paperclip's selection skips back to) is checked too: a session an earlier run's refusal or failure made unusable is not kept
// just because the follow-up after it did no provider work.
// The pointer can name the follow-up itself (the failure record writes it), while the checkpoint's real owner is the earlier refused run: the owner is checked
// whatever the pointer names.
it.each(["native_event_replay_conflict", "native_checkpoint_resume_refused"])("a refused earlier run (%s) is not kept even when the pointer names the follow-up", async earlierFailedWith => {
  const f = await lostFollowUp({ stamp: true, checkpointRun: "source", earlierFailedWith, pointerOn: "source" });
  const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.source));
  expect(await continuationKeepsSession(db, { companyId: f.companyId, issueId: f.issueId, agentId: source!.agentId, sourceRunId: f.source })).toBe(false);
}, 60_000);

it.each(["native_event_replay_conflict", "native_checkpoint_resume_refused", "native_provider_state_incompatible"])("an earlier run that ended %s is not kept through its follow-up", async earlierFailedWith => {
  const context = await retriedContext(await lostFollowUp({ checkpointRun: "source", earlierFailedWith }));
  expect(context.forceFreshSession).toBe(true);
}, 60_000);

// A later kept Retry C failed after provider progress with an exact-resume refusal and the saved pointer names C: a late reconciliation of the no-work follow-up B
// must not nominate C's refused session.
it("a pointer on a LATER refused run is not kept through the earlier no-work follow-up", async () => {
  const f = await lostFollowUp({ stamp: true, checkpointRun: "source" });
  const later = randomUUID();
  const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.source));
  await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source!.agentId, id: later, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native",
    status: "failed", driverKind: "pi_rpc", nativeSessionId: source!.nativeSessionId, errorCode: "native_session_interrupted", startedAt: new Date(), finishedAt: new Date(),
    resultJson: { nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } }, contextSnapshot: { issueId: f.issueId },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId: source!.nativeSessionId, providerSessionId: "provider-session", cursor: null,
      identity: { companyId: f.companyId, agentId: source!.agentId, issueId: f.issueId, runId: later, sessionId: source!.nativeSessionId } } } });
  await db.update(agentTaskSessions).set({ lastRunId: later }).where(eq(agentTaskSessions.taskKey, f.issueId));
  expect(await continuationKeepsSession(db, { companyId: f.companyId, issueId: f.issueId, agentId: source!.agentId, sourceRunId: f.source })).toBe(false);
}, 60_000);
