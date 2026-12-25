import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createPostgresRunDispatchAdapter } from "../../modules/run-dispatch/adapters/postgres.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

// A person writes after a run was cancelled. The message is let in with the permission to go on after that run, and its own run waits in
// the queue. The server is still saving the files of the cancelled run then, so the new run is withheld before it starts, and the message
// goes back to the queue. Its next run must not show the permission of the withheld one: it stopped before it began, and the message was
// never answered. Real PostgreSQL, the product's own gate and admission; no run starts here.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported).each([["one server", ""], ["several servers", "true"]])("a message whose run was withheld before it started, %s", (_name, shared) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const companyId = randomUUID(), person = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("withheld-message-");
    db = createDb(database.connectionString) as unknown as Db;
    await db.insert(authUsers).values({ id: person, name: "Member", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "WHM", defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
  }, 120_000);
  afterAll(async () => { await (db as unknown as ReturnType<typeof createDb>)?.$client.end(); await database?.cleanup(); });
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared); closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); vi.unstubAllEnvs(); });

  /** The message is let in, and its run waits in the queue while the files of the cancelled run are being saved. */
  async function letIn() {
    const issueId = randomUUID(), cancelledId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), at = (minutes: number) => new Date(Date.now() - minutes * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    const run = { companyId, agentId, issueId, invocationSource: "automation", triggerDetail: "system", responsibleUserId: person };
    await db.insert(heartbeatRuns).values({ ...run, id: cancelledId, nativeIssueId: issueId, runtimeMode: "native", status: "cancelled", createdAt: at(30), startedAt: at(30), finishedAt: at(20),
      errorCode: "cancelled", error: "A newer change replaced this run", nativePhase: "terminal_failure", nativeSessionId: randomUUID(), runnerInstanceId: randomUUID(), contextSnapshot: { issueId } });
    await db.insert(nativeRunFinalizations).values({ runId: cancelledId, companyId, issueId, phase: "terminal_failure", attempt: 1, failureCode: "native_continuation_requires_reconciliation" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body: "Check May.", createdAt: at(15), updatedAt: at(15) }).returning();
    const continuation = { previousRunId: cancelledId, commentId: comment!.id };
    const said = { issueId, taskId: issueId, wakeReason: "issue_commented", source: "issue.comment", wakeCommentIds: [comment!.id], wakeCommentId: comment!.id };
    const contextSnapshot = { ...said, previousRunId: cancelledId, forceFreshSession: true, explicitUserContinuation: continuation };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system", status: "queued", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, requestedAt: at(15), payload: { issueId, mutation: "comment", commentId: comment!.id, _paperclipWakeContext: said } });
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "queued", createdAt: at(14), wakeupRequestId: wakeId, contextSnapshot });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    const hold = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", ownerType: "system",
      status: "resolved", returnOwnerAgentId: agentId, nextAction: "Check the run." };
    // The permission stands with the hold it settled, for that one run.
    await db.insert(issueRecoveryActions).values({ ...hold, fingerprint: `let-in:${cancelledId}`, outcome: "cancelled", resolvedAt: at(14),
      evidence: { runId: cancelledId, explicitUserContinuation: { ...continuation, actorId: person, runId, recordedAt: at(14).toISOString() } } } as never);
    const [files] = await db.insert(issueRecoveryActions).values({ ...hold, fingerprint: `files:${cancelledId}`, outcome: "blocked", resolvedAt: at(13),
      evidence: { runId: cancelledId, automaticRecovery: { policy: "preserve_without_replay_v1", runId: cancelledId, replay: "blocked", actionOutcome: "unknown", recordedAt: at(13).toISOString() } } } as never).returning();
    const wake = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)))[0]!;
    return { issueId, runId, commentId: comment!.id, contextSnapshot, wake,
      filesSaved: () => db.update(issueRecoveryActions).set({ outcome: "restored", evidence: { runId: cancelledId } }).where(eq(issueRecoveryActions.id, files!.id)),
      /** As the server lets a saved message in anew. */
      async again() {
        const saved = await wake(), { _paperclipWakeContext: context, ...payload } = saved.payload as Record<string, Record<string, unknown>>;
        await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload, contextSnapshot: { ...context },
          requestedByActorType: "user", requestedByActorId: person, queuedCommentRequestId: wakeId, idempotencyKey: `again:${wakeId}` });
        return (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued"))));
      } };
  }
  /** The run asks for this before it begins. */
  const begins = (t: Awaited<ReturnType<typeof letIn>>, run: typeof heartbeatRuns.$inferSelect) => buildExecutionContinuation({ db, companyId, issueId: t.issueId, agentId, runId: run.id,
    context: run.contextSnapshot!, summary: null, exposeLowTrustRaw: false });

  it("goes back without that run's permission, and its next run begins", async () => {
    const t = await letIn();
    await expect(createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: t.runId, companyId, expectedStatus: "queued", issueId: t.issueId, now: new Date() } as never))
      .resolves.toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const saved = await t.wake();
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { _paperclipWakeContext: { wakeCommentIds: [t.commentId] } } });
    expect(saved.payload!._paperclipWakeContext).not.toHaveProperty("explicitUserContinuation");
    await t.filesSaved();
    const [next, ...more] = await t.again();
    expect(more).toEqual([]);
    await expect(begins(t, next!)).resolves.toMatchObject({ originCommentIds: [t.commentId] });
  }, 60_000);

  it("begins as well when the message already lies there with such a permission", async () => {
    const t = await letIn();
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, t.runId));
    const saved = await t.wake();
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, payload: { ...saved.payload, _paperclipWakeContext: t.contextSnapshot } }).where(eq(agentWakeupRequests.id, saved.id));
    await t.filesSaved();
    const [next, ...more] = await t.again();
    expect(more).toEqual([]);
    await expect(begins(t, next!)).resolves.toMatchObject({ originCommentIds: [t.commentId] });
  }, 60_000);
});
