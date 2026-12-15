// test-budget:allow-standalone-db: exercise the real chat outbox, restart Retry and competing wake admissions in one isolated queue.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { deliverConversationComments, prepareConversationTurn } from "../agent-conversations.js";
import { heartbeatService } from "../heartbeat.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { buildPaperclipWakePayload } from "./run-preparation.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("interrupted-followup-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

const shouldCarry = ["superseded", "no retry", "late retry", "retry wins"];
it.each([...shouldCarry, "answered", "turn started", "tool started", "new session", "later attempt", "different generation",
  "stopped", "unrelated failure", "deleted", "different person"])(
  "delivers each still-owed message once after losing a runner: %s", async scenario => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), actor = "local-board";
    const source = randomUUID(), wakeId = randomUUID(), first = randomUUID(), followup = randomUUID(), notice = randomUUID();
    const earlier = new Date(Date.now() - 30_000);
    const scope = { companyId, agentId };
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "paperclip_runner", status: "running",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const chat = { id: issueId, companyId, conversationAgentId: agentId };
    await db.insert(issues).values({ ...chat, title: "Chat", assigneeAgentId: agentId, responsibleUserId: actor,
      status: "in_progress", conversationState: "waiting", conversationUserId: actor, conversationSessionGeneration: scenario === "different generation" ? 1 : 0 });
    const person = { companyId, issueId, authorType: "user", authorUserId: actor } as const;
    await db.insert(issueComments).values({ ...person, id: first, body: "First question", createdAt: earlier, updatedAt: earlier,
      deletedAt: scenario === "deleted" ? new Date() : null });
    const request = { ...scope, source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: actor };
    await db.insert(agentWakeupRequests).values({ ...request, id: wakeId, status: "failed", runId: source,
      requestedByActorId: scenario === "different person" ? "other-user" : actor, reason: "issue_commented", idempotencyKey: `conversation-comment:${first}`, payload: { issueId, commentId: first } });
    const remoteRunnerRecovery = { stage: "process_verification", reason: "process_not_running", runnerSettled: true, runnerLifecycle: "ready" };
    await db.insert(heartbeatRuns).values({ ...scope, id: source, issueId, nativeIssueId: issueId, wakeupRequestId: wakeId,
      runtimeMode: "native", status: "failed", errorCode: "native_session_interrupted", error: scenario === "unrelated failure" ? "adapter_failed" : "runner_remote_process_identity_unavailable",
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentIds: scenario === "no retry" ? [first, notice] : [first],
        wakeCommentId: first, conversationSessionGeneration: 0 },
      resultJson: { remoteRunnerRecovery, ...(scenario === "stopped" ? { personStop: { returned: [first] } } : {}) }, createdAt: earlier, startedAt: earlier, finishedAt: new Date() });
    await db.insert(heartbeatRunEvents).values({ ...scope, runId: source, eventType: "native.remote_runner_recovery_failed", seq: 2,
      payload: { remoteRunnerRecovery } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: source, phase: "terminal_failure", attempt: 1,
      failureCode: "native_session_interrupted", failureDetail: { message: "runner_remote_process_identity_unavailable", recoverable: false } });
    const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: source, provider: "boat", providerLeaseId: randomUUID() };
    await db.insert(environmentLeases).values({ ...lease, status: "expired", cleanupStatus: "success", releasedAt: new Date(),
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
    // Occupy the only execution slot on other work so the actual winner stays queued for inspection.
    await db.insert(heartbeatRuns).values({ ...scope, status: "running", startedAt: earlier });
    if (scenario === "turn started" || scenario === "tool started") await db.insert(heartbeatRunEvents).values({ ...scope, runId: source,
      eventType: scenario === "turn started" ? "turn.started" : "tool.execution.started", seq: 1 });
    if (scenario === "later attempt") await db.insert(heartbeatRuns).values({ ...scope, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "succeeded", finishedAt: new Date() });
    if (scenario === "answered") await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId,
      createdByRunId: source, body: "First answer" });
    await db.insert(issueComments).values([{ companyId, issueId, id: notice, authorType: "system", body: "New session", conversationSessionGeneration: 0 },
      { ...person, id: followup, body: scenario === "new session" ? "/new" : "Second question", clientRequestId: randomUUID() }]);
    const service = heartbeatService(db);
    const retry = scenario === "superseded" || scenario === "retry wins" ? await requestInterruptedNativeTurnRetry(db, source) : null;
    if (scenario === "retry wins") {
      await db.insert(agentWakeupRequests).values({ ...request, reason: "issue_execution_deferred", status: "deferred_issue_execution",
        idempotencyKey: `conversation-comment:${followup}`, payload: { issueId, commentId: followup, executionWait: { reason: "execution_recovery" },
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", commentId: followup, wakeCommentId: followup, wakeCommentIds: [followup] } } });
    } else {
      await deliverConversationComments(db, chat, service.wakeup);
    }
    if (retry) {
      if (!retry.requested) throw new Error(retry.reason);
      await service.resumeTaskRetry(companyId, retry.requestId);
      const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId));
      expect(receipt.status).toBe(scenario === "superseded" ? "skipped" : "coalesced");
      if (scenario === "superseded") expect(receipt.error).toBe("task_retry_superseded");
    } else if (scenario === "late retry") {
      expect(await requestInterruptedNativeTurnRetry(db, source)).toEqual({ requested: false, reason: "retry_stale" });
    }
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toHaveLength(1);
    const [winner] = queued;
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, winner.wakeupRequestId!));
    const expected = shouldCarry.includes(scenario) ? [first, followup] : [followup];
    expect(winner.contextSnapshot?.wakeCommentIds).toEqual(expected);
    expect(winner.contextSnapshot?.wakeCommentId).toBe(followup);
    expect(queuedCommentIdsFromWakePayload(wake.payload)).toEqual(expected);
    const { context } = await prepareConversationTurn(db, winner);
    const payload = await buildPaperclipWakePayload({ db, ...scope, runId: winner.id, contextSnapshot: context });
    expect(payload?.comments.map(comment => comment.id)).toEqual(expected);
  });
