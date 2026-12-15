import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, runIdentityContexts,
} from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { ensureFreshContinuation, FRESH_CONTINUATIONS_PER_HOUR, FRESH_CONTINUATION_SCHEMA } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("delivery of a person's saved messages during hourly back-off", () => {
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID(), author = randomUUID();
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-shared-recovery-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values([owner, author].map(id => ({
      id, name: id === owner ? "Owner" : "Author", email: `${id}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companies).values({ id: companyId, name: "Shared work", issuePrefix: "SHR", defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values([owner, author].map(principalId => ({
      companyId, principalId, principalType: "user", status: "active", membershipRole: "member",
    })));
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
  });

  afterAll(async () => {
    if (db) {
      await heartbeatService(db).drainActiveRunExecutions();
      await db.$client.end();
    }
    await temporary?.cleanup();
  });

  async function backedOffTask(foreignWriter: boolean, chat = false) {
    const issueId = randomUUID(), runId = randomUUID();
    const processStartedAt = new Date();
    const child = spawnSync(process.execPath, ["-e", "process.exit(1)"]);
    expect(child.status).toBe(1);
    const finishedAt = new Date();
    await db.insert(issues).values({ id: issueId, companyId, title: "Shared task", status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: owner, statusVersion: 4, blockedTransitionAt: finishedAt,
      ...(chat ? { scope: "chat", conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" as const } : {}) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "assignment",
      runtimeMode: "legacy", status: "failed", errorCode: "process_lost", error: "process_lost", responsibleUserId: owner,
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 61_000),
      contextSnapshot: { issueId, wakeReason: "issue_assigned" }, runnerProfileJson: { adapterDispatch: { adapterType: "process" } },
      processPid: child.pid, processStartedAt, processHostHash: foreignWriter ? "other-process-space" : currentProcessSpaceHash(),
    });
    const oldestAttempt = randomUUID();
    await db.insert(issueRecoveryActions).values(Array.from({ length: FRESH_CONTINUATIONS_PER_HOUR }, (_, index) => ({
      id: index === 0 ? oldestAttempt : randomUUID(),
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved", outcome: "restored",
      ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`, nextAction: "continued",
      evidence: { runId: randomUUID(), continuationDelivery: "delivered", freshContinuation: {
        schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), trigger: "held_recovery",
        recordedAt: new Date(Date.now() - (FRESH_CONTINUATIONS_PER_HOUR - index + 1) * 60_000).toISOString(),
      } },
    })));
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "process_lost", freshContinuationCheck: {
        kind: "backoff", checks: 1, checkedAt: Date.now(), nextCheckAt: Date.now() + 3_000_000,
      } },
    }).returning();
    return { issueId, runId, holdId: hold!.id, oldestAttempt };
  }

  async function waitingComments(issueId: string) {
    const wakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).orderBy(agentWakeupRequests.requestedAt);
    return wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload).map(id => ({ id, author: wake.requestedByActorId })));
  }

  // A system retry inherits its predecessor's identity. When the controller can
  // prove exit, a second member's instruction must run under the member instead.
  it.each(["local", "split", "unproven"])("preserves the shared task comment and its author (%s)", async scenario => {
    const { issueId, runId, holdId } = await backedOffTask(scenario !== "local");
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author,
      body: "Please continue with my instruction." }).returning();
    const commentId = comment!.id;
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: author, payload: { issueId, commentId, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } });
    if (scenario === "split") {
      // Model two PID spaces on one test host: after API admission, present the
      // controller's local view of the very same exited child for disposition.
      await db.update(heartbeatRuns).set({ processHostHash: currentProcessSpaceHash() })
        .where(eq(heartbeatRuns.id, runId));
    }
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();

    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    if (scenario === "unproven") {
      // Neither process can prove exit. No system run may take the comment early.
      expect(runs.map(run => run.id)).toEqual([runId]);
      expect(await waitingComments(issueId)).toEqual([{ id: commentId, author }]);
      return;
    }
    expect(hold!.evidence).toMatchObject({ freshContinuation: { personInput: true, delivery: "saved_input", isolation: "writer_ended" } });
    const carrying = runs.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(commentId)
      || run.contextSnapshot?.wakeCommentId === commentId);
    expect(carrying.map(run => ({ reason: run.contextSnapshot?.wakeReason, user: run.responsibleUserId, status: run.status })))
      .toEqual([{ reason: "issue_commented", user: author, status: "succeeded" }]);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, carrying[0]!.wakeupRequestId!));
    expect(wake).toMatchObject({ requestedByActorType: "user", requestedByActorId: author });
    const [identity] = await db.select().from(runIdentityContexts).where(and(
      eq(runIdentityContexts.runId, carrying[0]!.id), eq(runIdentityContexts.messageId, commentId)));
    expect(identity).toMatchObject({ responsibleUserId: author, status: "accepted" });
  }, 60_000);

  it("keeps the chat reset between two saved messages when the previous writer cannot be verified", async () => {
    const { issueId, runId, holdId, oldestAttempt } = await backedOffTask(true, true);
    const ids: string[] = [];
    for (const body of ["Before the reset", "/new", "After the reset"]) {
      const createdAt = new Date(Date.now() - (3 - ids.length) * 5_000);
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
        body, createdAt }).returning();
      ids.push(comment!.id);
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedAt: createdAt,
        requestedByActorType: "user", requestedByActorId: owner,
        payload: withQueuedCommentIdsInWakePayload({ issueId, commentId: comment!.id,
          executionWait: { reason: "execution_recovery", message: "Waiting for execution recovery.", recoveryActionId: holdId },
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", ...(body === "/new" ? { forceFreshSession: true } : {}) },
        }, [comment!.id]) });
    }
    const continueChat = () => ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
    expect(await continueChat()).toMatchObject({ kind: "backoff" });
    expect(await waitingComments(issueId)).toEqual(ids.map(id => ({ id, author: owner })));
    // Roll one prior attempt out of the hourly ledger without a wall-clock wait.
    const expired = new Date(Date.now() - 61 * 60_000).toISOString();
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuation,recordedAt}', to_jsonb(${expired}::text))` }).where(eq(issueRecoveryActions.id, oldestAttempt));
    expect(await continueChat()).toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const turns = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(heartbeatRuns.createdAt);
    expect(turns.filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).length).map(run => ({
      input: queuedCommentIdsFromRunContext(run.contextSnapshot), generation: run.contextSnapshot?.conversationSessionGeneration,
      reset: run.contextSnapshot?.conversationReset === true, status: run.status,
    }))).toEqual(ids.map((id, i) => ({ input: [id], generation: i === 0 ? 0 : 1, reset: i === 1, status: "succeeded" })));
  }, 60_000);
});
