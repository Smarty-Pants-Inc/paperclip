import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, chatActions, chatEndpoints, companies, createDb, heartbeatRuns, issueRecoveryActions,
  issues, nativeRunFinalizations, toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import {
  REVIEW_RETURN_CONTEXT_KEY, REVIEW_RETURN_WAKE_REASON, REVIEW_WRITER_RETURN_KIND, reviewReturnWakeKey,
} from "./chat-channels/github/review-writer-return.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A failed attempt run of an open review-writer return, on a real database. Paperclip's fallback hands a
 * failure only a person can fix to that person, and leaves any other failure of the attempt to the ledger,
 * which owns its successor.
 */
suite("review-return attempt failures: the person's, or the ledger's", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-review-return-person-owned-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "RRP",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, agent_wakeup_requests,
      heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** The ledger's first attempt of an open return: its wake carries the attempt key, its run the return ids. */
  async function failedAttempt(errorCode: string) {
    const issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), returnId = randomUUID();
    const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: `GitHub ${applicationId}`, type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub",
      uid: connectionId, transport: "chat_sdk", connectionPurpose: "channel", enabled: true, status: "active" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github",
      publicId: endpointId, assignedAgentId: agentId });
    await db.insert(chatActions).values({ id: returnId, companyId, endpointId, kind: REVIEW_WRITER_RETURN_KIND,
      providerActionId: `review-return:${returnId}`, status: "received", result: { state: "parked", attempt: 1 } as never });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fix the review findings", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system",
      reason: REVIEW_RETURN_WAKE_REASON, status: "completed", requestedByActorType: "system",
      idempotencyKey: reviewReturnWakeKey(returnId, 1) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode, error: errorCode, wakeupRequestId: wakeId,
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000),
      responsibleUserId: userId, nativePhase: "terminal_failure",
      contextSnapshot: { issueId, wakeReason: REVIEW_RETURN_WAKE_REASON, [REVIEW_RETURN_CONTEXT_KEY]: { returnId, attempt: 1 } } });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Continue the task.", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } });
    return { issueId, runId };
  }
  const successors = async (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));

  it("hands an attempt that failed for a person's reason to that person, at recovery and at the ledger's admission", async () => {
    const f = await failedAttempt("codex_auth_required");
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "person_owned", reason: "codex_auth_required" });
    // The ledger's own admission of its next attempt gets the same answer, and then ends the return.
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "continuation_wake", delivery: "caller_owns" }))
      .toMatchObject({ kind: "person_owned", reason: "codex_auth_required" });
    expect(await successors(f.runId)).toHaveLength(0);
  }, 60_000);

  it("leaves any other failure of the attempt to the ledger, which owns its successor", async () => {
    const f = await failedAttempt("native_runner_process_exited");
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "exact_recovery_pending", reason: "review_return_owns_successor" });
    expect(await successors(f.runId)).toHaveLength(0);
  }, 60_000);
});
