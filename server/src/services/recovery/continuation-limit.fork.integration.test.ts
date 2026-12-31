import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, principalPermissionGrants, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentService } from "../agents.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { heartbeatService } from "../heartbeat.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { createPluginEventBus } from "../plugin-event-bus.js";
import { buildHostServices } from "../plugin-host-services.js";
import { parkConfigurationSupersession, requeueConfigurationSupersession } from "../heartbeat/configuration-supersession.js";
import { requestInterruptedNativeTurnRetry } from "../heartbeat/restart-interrupted-turn.js";

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let queue: ReturnType<typeof heartbeatService>;
const app = express();
const userId = "local-board";
const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000);

beforeAll(async () => {
  pg = await startEmbeddedPostgresTestDatabase("continuation-limit-");
  db = createDb(pg.connectionString);
  queue = heartbeatService(db);
  await db.insert(authUsers).values({ id: userId, name: "Board", email: "board@example.test", emailVerified: true,
    createdAt: ago(300), updatedAt: ago(300) });
  app.use(express.json(), actorMiddleware(db, { deploymentMode: "local_trusted" }));
  app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())))));
  app.use(errorHandler);
}, 90_000);

afterAll(async () => {
  await queue?.drainActiveRunExecutions();
  await db?.$client.end();
  await pg?.cleanup();
});

// Keep the only slot occupied so the real queue admits work but never launches an adapter.
async function atLimit() {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), peer = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: companyId.slice(0, 8),
    defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values([
    { companyId, principalType: "user", principalId: userId, membershipRole: "admin", status: "active" },
    { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" },
  ]);
  for (const id of [agentId, peer]) await db.insert(agents).values({ id, companyId, name: id, role: "engineer",
    status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
  const other = randomUUID();
  for (const id of [issueId, other]) await db.insert(issues).values({ id, companyId, title: "Write release notes",
    status: "in_progress", assigneeAgentId: agentId, createdByUserId: userId, createdAt: ago(300), updatedAt: ago(15) });
  const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other, status: "running",
    responsibleUserId: userId, contextSnapshot: { issueId: other } }).returning();
  await db.insert(issueRecoveryActions).values(Array.from({ length: 8 }, (_, index) => ({
    companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "system", status: "resolved",
    outcome: "restored", cause: "fresh_continuation", fingerprint: randomUUID(), nextAction: "Continued",
    evidence: { continuationDelivery: "delivered", freshContinuation: { schema: "paperclip.fresh-continuation.v1",
      sourceRunId: randomUUID(), recordedAt: ago(90 + index * 20).toISOString() } },
  })));

  const wake = (reason: string, actor: "agent" | "system" = "agent", allowRunCoalescing = true) =>
    queue.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason, payload: { issueId },
      requestedByActorType: actor, requestedByActorId: actor === "agent" ? peer : null,
      contextSnapshot: { responsibleUserId: userId }, allowRunCoalescing });
  const queued = async () => {
    const rows = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
    expect(rows).toHaveLength(1);
    return rows[0]!;
  };
  const end = (id: string) => queue.cancelRun(id, "Start stalled", { suppressImmediateRecovery: true });

  // The next failure goes through disposition, not a direct read of the counter.
  async function settle() {
    const runId = randomUUID(), actionId = randomUUID();
    const [task] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date() })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", nativePhase: "terminal_failure", errorCode: "native_session_interrupted",
      error: "Private diagnostic", startedAt: new Date(), finishedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    const cause = "native_continuation_requires_reconciliation";
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: cause });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", returnOwnerAgentId: agentId, cause, fingerprint: `native-continuation:${runId}`,
      nextAction: "Review the interruption", evidence: { runId, originalFailureCode: "native_session_interrupted",
        nativeFailureBlock: { runId, statusVersion: task!.statusVersion } } });
    await settleUnrecoverableExecutions(db);
    const [action] = await db.select().from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, actionId)));
    return action!;
  }
  return { companyId, issueId, agentId, peer, busy: busy!.id, wake, queued, end, settle };
}

it.each([
  "an agent, alone", "an agent, into a waiting run", "an agent, into the waiting run of a person's older message", "an agent, put off",
  "an agent, waiting for files", "an agent, waiting for files until its configuration changes", "a plugin", "the system",
])("keeps the eight attempts when task_retry comes from %s", async mode => {
  const f = await atLimit();
  const { companyId, issueId, agentId } = f;
  const first = /into|put off/.test(mode) ? await f.wake("follow_up") : null;
  if (mode.includes("older message")) {
    // Written before all eight attempts, and still waiting behind a run that never started.
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please go on.",
      createdAt: ago(250), updatedAt: ago(250) }).returning();
    await queue.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", payload: { issueId, commentId: message!.id },
      requestedByActorType: "user", requestedByActorId: userId, contextSnapshot: { issueId, wakeReason: "issue_commented", source: "issue.comment",
        wakeCommentId: message!.id, wakeCommentIds: [message!.id], responsibleUserId: userId }, allowRunCoalescing: false });
    await db.update(agentWakeupRequests).set({ requestedAt: ago(250), createdAt: ago(250) })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorType, "user")));
    await f.end(first!.id);
    await queue.resumeQueuedRuns();
  }
  const waiting = mode.includes("into") ? await f.queued() : null;
  if (mode === "a plugin") {
    const events = createPluginEventBus();
    await buildHostServices(db, randomUUID(), "paperclip.example", events).issues.requestWakeup({ issueId, companyId, reason: "task_retry", actorAgentId: f.peer });
  } else {
    const retry = await f.wake("task_retry", mode === "the system" ? "system" : "agent", mode !== "an agent, put off");
    if (waiting) expect(retry?.id).toBe(waiting.id);
    if (mode === "an agent, put off") {
      expect(retry).toBeNull();
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
        .toContainEqual(expect.objectContaining({ requestedByActorType: "agent", status: "deferred_issue_execution" }));
      await f.end(first!.id);
      await queue.resumeQueuedRuns();
    }
  }
  let run = await f.queued();
  expect(run.contextSnapshot?.wakeReason).toBe("task_retry");
  await f.end(run.id);
  if (mode.includes("files")) {
    // A busy directory defers the start. The queue copies the agent's reason onto a request of its own.
    const scheduled = await queue.scheduleBoundedRetry(run.id, {
      retryReason: "agent_directory_busy", wakeReason: "agent_directory_busy_retry", preserveWakeContext: true,
    });
    expect(scheduled).toMatchObject({ outcome: "scheduled", run: { contextSnapshot: { wakeReason: "task_retry" } } });
    if (scheduled.outcome !== "scheduled" || !scheduled.dueAt) throw new Error("Missing scheduled attempt");
    await queue.promoteDueScheduledRetries(scheduled.dueAt);
    run = await f.queued();
    expect(run).toMatchObject({ id: scheduled.run!.id, scheduledRetryReason: "agent_directory_busy" });
    if (mode.includes("configuration")) {
      // The run is preparing when its configuration changes: it goes back to the queue, no longer marked as scheduled.
      const [preparing] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), executionStage: "preparing",
        runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id))).returning();
      await db.update(issues).set({ executionRunId: run.id })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      expect(await parkConfigurationSupersession(db, preparing!)).toBe("parked");
      expect(await requeueConfigurationSupersession(db, preparing!)).toBe(true);
      const again = await f.queued();
      expect(again).toMatchObject({ id: run.id, scheduledRetryReason: null, contextSnapshot: { wakeReason: "task_retry" } });
    }
    await f.end(run.id);
    // The end of a start that had begun leaves a hold of its own. The next failure is what counts here.
    await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date() })
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.status, "active")));
  }
  expect(await f.settle()).toMatchObject({ status: "resolved", outcome: "blocked",
    evidence: { freshContinuationCheck: { reason: "fresh_continuation_limit_reached", nextCheckAt: null } } });
}, 60_000);

it.each(["Retry", "delegated Retry", "restart Retry"])("starts again after eight attempts on %s", async mode => {
  const f = await atLimit();
  const { companyId, issueId, agentId } = f;
  const runId = randomUUID();
  // The original request predates all eight attempts. Only its Retry is new.
  const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "assignment",
    reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: userId, requestedAt: ago(250),
    payload: { issueId }, status: "completed" }).returning();
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
    status: "failed", errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable",
    wakeupRequestId: wake!.id, responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
    createdAt: ago(12), startedAt: ago(11), finishedAt: ago(10) });
  if (mode === "restart Retry") {
    const result = await requestInterruptedNativeTurnRetry(db, runId);
    expect(result).toMatchObject({ requested: true });
    if (result.requested) await queue.resumeTaskRetry(companyId, result.requestId);
  } else {
    const press = request(app).post(`/api/issues/${issueId}/retry`);
    if (mode === "delegated Retry") {
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agentId,
        permissionKey: "tasks:retry", grantedByUserId: userId });
      const key = await agentService(db).createApiKey(agentId, "test", undefined, { responsibleUserId: userId });
      press.set("Authorization", `Bearer ${key.token}`).set("x-paperclip-run-id", f.busy);
    }
    const result = await press.send({ observedRunId: runId, idempotencyKey: randomUUID() });
    expect(result.status, JSON.stringify(result.body)).toBe(202);
    if (mode === "delegated Retry") {
      expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, issueId),
        eq(activityLog.action, "issue.retry_requested_by_agent")))).toMatchObject([{ actorId: agentId, details: { grantedByUserId: userId } }]);
    }
  }
  const run = await f.queued();
  expect(run.contextSnapshot?.wakeReason).toBe("task_retry");
  expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.reason, "task_retry")))).toContainEqual(expect.objectContaining({
      requestedByActorType: "user", requestedByActorId: userId,
    }));
  await f.end(run.id);
  expect(await f.settle()).toMatchObject({ outcome: "restored", evidence: { continuationDelivery: "pending" } });
}, 60_000);

it.each(["comment", "message", "success"])("starts again after eight attempts on %s", async mode => {
  const { companyId, issueId, agentId, queued, end, settle } = await atLimit();
  if (mode === "comment") {
    await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please continue." });
  } else if (mode === "success") {
    await db.insert(heartbeatRuns).values({ companyId, issueId, agentId, status: "succeeded", finishedAt: ago(5),
      createdAt: ago(10), contextSnapshot: { issueId, wakeReason: "task_retry" } });
  } else {
    // The comment route can answer before the queue commits the wake.
    let notify!: () => void;
    const admitted = new Promise<void>(resolve => { notify = resolve; });
    const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "heartbeat.run.queued") notify();
    });
    try {
      await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Continue from here." }).expect(201);
      await admitted;
    } finally {
      unsubscribe();
    }
    const run = await queued();
    expect(run.contextSnapshot?.wakeReason).toBe("issue_commented");
    await end(run.id);
  }
  expect(await settle()).toMatchObject({ outcome: "restored", evidence: { continuationDelivery: "pending" } });
}, 60_000);
