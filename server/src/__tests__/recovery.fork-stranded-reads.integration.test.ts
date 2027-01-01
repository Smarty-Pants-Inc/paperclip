// test-budget:allow-standalone-db: observe actual recovery statements and task locks in an isolated database.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, companies, createDb, type Db, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  issueThreadInteractions, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { admitExplicitNativeContinuation } from "../services/explicit-native-continuation.js";
import { heartbeatService } from "../services/heartbeat.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { repairLostNativeReviews } from "../services/recovery/pending-native-review-recovery.js";

const companyId = randomUUID(), agentId = randomUUID();
let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("stranded-reads-");
  db = createDb(postgres.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: "REV" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", status: "active" });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

afterAll(async () => {
  await db?.$client.end();
  await postgres?.cleanup();
});

it("leaves a live or completed review without reading reviewer history, but still finds unbound evidence", async () => {
  const calls: number[] = [];
  for (const status of ["queued", "running", "scheduled_retry", "succeeded", "failed"]) {
    const issueId = randomUUID(), card = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Submission", status: "in_review" });
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, kind: "request_confirmation",
      addresseeAgentId: agentId, effectiveResolverPolicy: "anyone", resolverPolicyProvenance: "explicit",
      payload: { version: 1, prompt: "Review", target: { type: "custom", key: "native_completion_review" } } });
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, status, contextSnapshot: { issueId, nativeReviewInteractionId: card } },
      { companyId, agentId, status: "succeeded", contextSnapshot: { issueId, nativeReviewInteractionId: randomUUID() } },
      { companyId, agentId, status: "succeeded", contextSnapshot: { nativeReviewInteractionId: card } },
    ]);
    const queries: string[] = [];
    db.$client.options.debug = (_, sql) => queries.push(sql);
    expect(await repairLostNativeReviews(db, { companyId, issueId })).toEqual({ repaired: 0 });
    // Even the failed turn has a successful sibling without an issue key. Never enter repair.
    expect(queries.some(query => query.includes("for update"))).toBe(false);
    calls.push(queries.filter(query => query.includes('from "heartbeat_runs"') && query.includes('"result_json"')).length);
  }
  expect(calls).toEqual([0, 0, 0, 0, 1]);
});

it("finds shutdown retries with the task read, including missing and conflicting typed task bindings", async () => {
  const ids = [randomUUID(), randomUUID(), randomUUID()];
  await db.insert(issues).values(ids.map(id => ({ id, companyId, title: "Retry", status: "in_progress", assigneeAgentId: agentId })));
  await db.insert(agentTaskSessions).values(ids.map(taskKey => ({ companyId, agentId, taskKey, adapterType: "paperclip_runner", goalStatus: "active" })));
  const until = new Date(Date.now() + 60_000);
  await db.insert(heartbeatRuns).values(ids.slice(0, 2).map((id, index) => ({
    companyId, agentId, issueId: index ? ids[2] : null, runtimeMode: "legacy", status: "interrupted",
    controllerBootId: randomUUID(), controllerLeaseExpiresAt: until, errorCode: "server_shutdown_interrupted",
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    contextSnapshot: { issueId: id, explicitUserContinuation: {} },
  })));
  const heartbeat = heartbeatService(db);
  const queries: string[] = [];
  db.$client.options.debug = (_, query) => queries.push(query);
  const deadlines: number[] = [];
  for (const issueId of ids) {
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, onDeferredDeadline: at => deadlines.push(at) });
  }
  expect(deadlines).toEqual([until.getTime(), until.getTime()]);
  const checks = queries.filter(query => query.includes("{executionRecovery,providerWorkStarted}"));
  expect(checks).toHaveLength(3);
  expect(checks.filter(query => !query.includes('from "issues"'))).toHaveLength(0);
});

it("does not defer an unrelated shutdown on every sweep", async () => {
  const issueId = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId, title: "Recover", status: "in_progress",
    assigneeAgentId: agentId, originKind: "stranded_issue_recovery" });
  await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "interrupted", finishedAt: new Date(),
    errorCode: "server_shutdown_interrupted", contextSnapshot: { issueId, explicitUserContinuation: {} },
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } });
  const deadlines: number[] = [];
  const result = await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId, issueId,
    onDeferredDeadline: at => deadlines.push(at) });
  expect(deadlines).toEqual([]);
  expect(result.escalated).toBe(1);
});

it.each([
  ["already interrupted", 1], ["already interrupted", 2],
  ["interrupted during sweep", 1], ["interrupted during sweep", 2],
  ["admitted and interrupted during sweep", 1], ["admitted and interrupted during sweep", 2],
] as const)("continues a recovery task's Retry once (%s, servers: %i)", async (order, count) => {
  const issueId = randomUUID(), runId = randomUUID(), observedRunId = randomUUID(), agentId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
  const scope = { companyId, issueId };
  const preparation = { ...scope, agentId, runtimeMode: "legacy", executionStage: "preparing",
    runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } };
  await db.insert(issues).values({ id: issueId, companyId, title: "Recover", status: "in_progress",
    assigneeAgentId: agentId, originKind: "stranded_issue_recovery" });
  // Retry authority must strictly postdate the source stop, even at millisecond precision.
  const stopped = new Date(Date.now() - 60_000);
  await db.insert(heartbeatRuns).values({ ...preparation, id: observedRunId, status: "failed",
    errorCode: "setup_failed", createdAt: stopped, finishedAt: stopped, contextSnapshot: { issueId } });
  const actorId = "board";
  const { requestId } = await requestTaskRetry({ db, ...scope, actorId, observedRunId, idempotencyKey: randomUUID() });
  type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
  const admit = async (tx: Tx) => {
    await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
    const explicitUserContinuation = await admitExplicitNativeContinuation({ db: tx as unknown as Db, ...scope, agentId, actorId,
      actorType: "user", reason: "task_retry", commentId: null, successorRunId: runId, taskRetryRequestId: requestId! });
    expect(explicitUserContinuation).toMatchObject({ previousRunId: observedRunId, taskRetryRequestId: requestId });
    await tx.insert(heartbeatRuns).values({ ...preparation, id: runId, status: "running", startedAt: new Date(),
      controllerBootId: randomUUID(), controllerLeaseExpiresAt: new Date(Date.now() + 60_000),
      responsibleUserId: actorId, contextSnapshot: { issueId, wakeReason: "task_retry", taskRetryRequestId: requestId,
        previousRunId: observedRunId, explicitUserContinuation } });
    await tx.update(agentWakeupRequests).set({ status: "coalesced", runId }).where(eq(agentWakeupRequests.id, requestId!));
  };
  const lateAdmission = order === "admitted and interrupted during sweep";
  const lateShutdown = order !== "already interrupted";
  if (!lateAdmission) await db.transaction(admit);

  const peer = count === 2 ? createDb(postgres.connectionString) : null;
  try {
    const servers = [heartbeatService(db), ...(peer ? [heartbeatService(peer)] : [])];
    const deadlines: number[] = [];
    const sweep = () => Promise.all(servers.map(server => server.reconcileStrandedAssignedIssues({
      ...scope, onDeferredDeadline: at => deadlines.push(at),
    })));
    const before = Date.now();
    let first: ReturnType<typeof sweep> | undefined;
    await db.transaction(async tx => {
      if (lateShutdown) {
        // Hold each server at the goal read, after candidates but before the latest run.
        await tx.execute(sql`lock table agent_task_sessions in access exclusive mode`);
        first = sweep();
        await expect.poll(async () => {
          const [locks] = await tx.execute<{ waiting: number }>(sql`
            select count(*)::int as waiting from pg_locks where not granted
            and relation = 'agent_task_sessions'::regclass and pg_backend_pid() = any(pg_blocking_pids(pid))`);
          return locks!.waiting;
        }, { timeout: 5_000 }).toBe(count);
      }
      if (lateAdmission) await admit(tx);
      await tx.update(heartbeatRuns).set({ status: "interrupted", finishedAt: new Date(),
        errorCode: "server_shutdown_interrupted", controllerLeaseExpiresAt: null }).where(eq(heartbeatRuns.id, runId));
    });
    const results = await (first ?? sweep());
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const children = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
    expect.soft(results.map(r => r.escalated)).toEqual(servers.map(() => 0));
    expect.soft((await task()).status).toBe("in_progress");
    expect.soft(await children()).toHaveLength(lateShutdown ? 0 : 1);
    expect.soft(deadlines).toHaveLength(lateShutdown ? count : 0);
    for (const at of deadlines) {
      expect(at).toBeGreaterThanOrEqual(before);
      expect(at).toBeLessThanOrEqual(Date.now());
    }
    deadlines.length = 0;
    await sweep();
    const successors = await children();
    expect(successors).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: "interrupted_preparation",
      contextSnapshot: { explicitUserContinuation: { previousRunId: runId, taskRetryRequestId: requestId } } }]);
    await sweep();
    expect(await children()).toEqual(successors);
    expect(await task()).toMatchObject({ status: "in_progress", executionRunId: successors[0]!.id });
    expect(deadlines).toEqual([]);
  } finally { await peer?.$client.end(); }
});
