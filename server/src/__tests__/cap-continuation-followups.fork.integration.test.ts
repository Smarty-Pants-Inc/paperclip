// test-budget:allow-standalone-db: fork-only caught RED for the open follow-ups of the tool-call cap continuation (the old first-turn input seal, queued dependency cancellation, Retry now, and the prepared-workspace Retry/configuration lock order); the owning suites are upstream files that fork cases may not extend
// Fork follow-ups of the Pi driver's per-run tool-call cap continuation (#2427): one case per open item.
// Real embedded PostgreSQL, real services; nothing is mocked. Each case also carries its control
// (the same steps with no cap continuation present) so the base 25fc05db behaviour is stated beside the RED.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issueRelations, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments,
} from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { parkConfigurationSupersession } from "../services/heartbeat/configuration-supersession.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS as START_EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "./helpers/embedded-postgres.js";

const CAP = "pi_tool_call_limit_reached";
const ACTION = "Wait for the release owner to confirm the environment.";
const OLD_SEAL_SCHEMA = "paperclip.first-turn-queued-input.v1";

describe("cap continuation follow-ups (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const userId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("cap-continuation-followups-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Release reviewer", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Cap follow-ups", issuePrefix: "CCF", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "owner" });
  }, START_EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  type Seeded = Awaited<ReturnType<typeof seed>>;

  /**
   * One task, one committed cap-reporting decision and one continuation attempt.
   * `capContinuation` false is the control: the same run shape with no cap continuation present.
   */
  async function seed(label: string, options: {
    capContinuation?: boolean;
    continuationStatus?: "scheduled_retry" | "queued" | "running";
    oldFirstTurnSeal?: boolean;
    executionLock?: boolean;
    preparedWorkspace?: boolean;
    coordinator?: "observed";
    scheduledRetryAt?: Date;
  } = {}) {
    const capContinuation = options.capContinuation !== false;
    const worker = randomUUID();
    await db.insert(agents).values({ id: worker, companyId, name: `Worker ${label}`, status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const issueId = randomUUID(), sourceId = randomUUID(), runId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID();
    const wakeId = randomUUID();
    const now = new Date();
    await db.insert(issues).values({ id: issueId, companyId, title: `Follow-up ${label}`, status: "in_progress",
      workMode: "standard", assigneeAgentId: worker, createdByUserId: userId, responsibleUserId: userId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "followup-test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: 1, objective: "Complete the task", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: `contract-${contractId}`, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: sourceId, companyId, agentId: worker, scopeKind: "issue", issueId,
      nativeIssueId: issueId, status: "succeeded", runtimeMode: "native", driverKind: "pi_rpc",
      completionContractId: contractId, completionContractSha256: `contract-${contractId}`,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" },
      startedAt: new Date(now.getTime() - 60_000), finishedAt: new Date(now.getTime() - 30_000) });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceId,
      completionContractId: contractId, serverFingerprint: `fp-${resultId}`, schemaStatus: "accepted",
      resultJson: { schemaVersion: 1, result: { reportedWorkDisposition: "blocked" } },
      canonicalSha256: `result-${resultId}` });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: sourceId,
      contractId, resultId, triggerKind: "completion_finished", triggerActorCompanyId: companyId,
      priorIssueStatus: "in_progress", priorStatusVersion: 0, priorDecisionId: null, policyVersion: "followup-test",
      assessmentJson: { blocker: { ownerKind: "external", scope: "task_wide", unblockAction: ACTION,
        reasonCode: "work_incomplete" } }, inputDigest: `assessment-${assessmentId}` });
    const appliedAt = new Date(now.getTime() - 20_000);
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: sourceId,
      assessmentId, decisionVersion: 1, policyVersion: "followup-test", fromStatus: "in_progress",
      toStatus: "in_progress", reasonCode: CAP, decisionJson: {}, decisionDigest: `decision-${decisionId}`,
      applicationState: "applied", appliedAt });
    await db.insert(nativeRunFinalizations).values({ runId: sourceId, companyId, issueId, phase: "committed",
      attempt: 1, resultId, assessmentId, decisionId });

    const status = options.continuationStatus ?? "scheduled_retry";
    const scheduledRetryAt = options.scheduledRetryAt ?? new Date(now.getTime() + 60_000);
    const oldSeal = options.oldFirstTurnSeal ? {
      schema: OLD_SEAL_SCHEMA, runId: sourceId, wakeupRequestIds: [], commentIds: [], interactionIds: [],
      claimedAt: new Date(now.getTime() - 50_000).toISOString(),
    } : undefined;
    const contextSnapshot: Record<string, unknown> = {
      issueId, taskId: issueId, taskKey: issueId,
      wakeReason: capContinuation ? CAP : "issue_assigned",
      ...(capContinuation ? { livenessContinuationSourceRunId: sourceId, livenessContinuationReason: CAP } : {}),
      ...(oldSeal ? { firstTurnQueuedInput: oldSeal } : {}),
    };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId: worker,
      source: "automation", triggerDetail: "system", reason: capContinuation ? CAP : "issue_assigned",
      status: "queued", runId, requestedByActorType: "system", requestedByActorId: "native_finalizer",
      payload: contextSnapshot });
    const prepared = options.preparedWorkspace ? {
      remoteWorkspace: {
        schema: "paperclip.remote-workspace-run.v1", workspaceId: randomUUID(), leaseId: randomUUID(),
        providerLeaseId: `lease-${label}`, remoteCwd: "/workspace", epoch: 1, state: "prepared", snapshotId: null,
      },
    } : undefined;
    const runnerProfileJson = {
      ...(prepared ?? {}),
      ...(status === "running" ? { adapterDispatch: { adapterType: "paperclip_runner" } } : {}),
    };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker, scopeKind: "issue", issueId,
      nativeIssueId: issueId, status, runtimeMode: "native", driverKind: "pi_rpc", responsibleUserId: userId,
      wakeupRequestId: wakeId, retryOfRunId: sourceId,
      scheduledRetryReason: capContinuation ? CAP : "transient_failure", scheduledRetryAttempt: 1,
      scheduledRetryAt, contextSnapshot,
      ...(Object.keys(runnerProfileJson).length > 0 ? { runnerProfileJson } : {}),
      ...(status === "running" ? { startedAt: now, executionStage: "preparing", nativeSessionId: randomUUID(),
        runnerInstanceId: randomUUID() } : {}),
    });
    if (options.executionLock) {
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    }
    if (options.coordinator === "observed") {
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
        attempt: 1, leaseOwner: null, resultId: null, assessmentId: null, decisionId: null });
    }
    return { worker, issueId, sourceId, runId, wakeId, decisionId, assessmentId, resultId, contractId };
  }

  const issueOf = (issueId: string) => db.select().from(issues).where(eq(issues.id, issueId)).then(rows => rows[0]!);
  const runOf = (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
  const taskRetryWakes = (issueId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "task_retry"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));

  it("(a) a configuration change withdraws a cap continuation even when its old first-turn input seal was copied from the source", async () => {
    const cap = await seed("config cap", { continuationStatus: "running", oldFirstTurnSeal: true, executionLock: true });
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, cap.runId));
    const result = await parkConfigurationSupersession(db, current!);
    // Expected on the fixed head: the cap branch runs, fences the cap turn and restores the reporting block.
    expect.soft(result).toBe("cap_withdrawn");
    expect.soft((await runOf(cap.runId)).resultJson?.cancellation).toBeTruthy();
    expect.soft((await issueOf(cap.issueId))).toMatchObject({ status: "blocked",
      unblockDescriptor: { owner: "board", action: ACTION } });

    // Control (base behaviour, and any run with no cap continuation present): an old first-turn seal
    // still makes the configuration change refuse before it touches the run or the board action.
    const ordinary = await seed("config ordinary", { capContinuation: false, continuationStatus: "running",
      oldFirstTurnSeal: true, executionLock: true });
    const [ordinaryCurrent] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ordinary.runId));
    expect(await parkConfigurationSupersession(db, ordinaryCurrent!)).toBe("refused");
    expect(await issueOf(ordinary.issueId)).toMatchObject({ status: "in_progress", unblockDescriptor: null });
  }, 120_000);

  it("(b) a queued dependency cancellation restores the cap's board action", async () => {
    const cap = await seed("Queued dependency cap", { continuationStatus: "queued" });
    const prerequisite = randomUUID();
    await db.insert(issues).values({ id: prerequisite, companyId, title: "Open prerequisite", status: "in_progress" });
    await db.insert(issueRelations).values({ companyId, issueId: prerequisite, relatedIssueId: cap.issueId, type: "blocks" });
    const heartbeat = heartbeatService(db);
    await heartbeat.resumeQueuedRunsForAgent(companyId, cap.worker);
    await heartbeat.drainActiveRunExecutions();
    // Expected on the fixed head: the cancelled queued cap attempt restores the original board wait.
    expect.soft(await runOf(cap.runId)).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked" });
    expect.soft(await issueOf(cap.issueId)).toMatchObject({ status: "blocked",
      executionRunId: null, checkoutRunId: null,
      unblockDescriptor: { owner: "board", action: ACTION } });

    // Control (base behaviour, no cap continuation present): the same queued cancellation clears the
    // execution lock and leaves the task as it was, without inventing a cap block.
    const ordinary = await seed("Queued dependency ordinary", { capContinuation: false, continuationStatus: "queued" });
    const ordinaryBlocker = randomUUID();
    await db.insert(issues).values({ id: ordinaryBlocker, companyId, title: "Open prerequisite (control)",
      status: "in_progress" });
    await db.insert(issueRelations).values({ companyId, issueId: ordinaryBlocker,
      relatedIssueId: ordinary.issueId, type: "blocks" });
    await heartbeat.resumeQueuedRunsForAgent(companyId, ordinary.worker);
    await heartbeat.drainActiveRunExecutions();
    expect(await runOf(ordinary.runId)).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked" });
    expect(await issueOf(ordinary.issueId)).toMatchObject({ status: "in_progress",
      executionRunId: null, checkoutRunId: null, unblockDescriptor: null });
  }, 120_000);

  it("(c) the scheduled Retry now button saves the person's own Retry instead of speeding up the automatic continuation", async () => {
    const cap = await seed("Retry now cap", { continuationStatus: "scheduled_retry" });
    const heartbeat = heartbeatService(db);
    const now = new Date();
    await heartbeat.retryScheduledRetryNow({ issueId: cap.issueId,
      actor: { actorType: "user", actorId: userId }, now });
    // Expected on the fixed head: the person's click withdraws the automatic continuation, restores the
    // board action and saves a person's task_retry receipt instead of promoting the cap run.
    expect.soft(await runOf(cap.runId)).toMatchObject({ status: "cancelled" });
    expect.soft(await issueOf(cap.issueId)).toMatchObject({ status: "blocked",
      unblockDescriptor: { owner: "board", action: ACTION } });
    expect.soft(await taskRetryWakes(cap.issueId)).toMatchObject([{ requestedByActorType: "user",
      requestedByActorId: userId }]);

    // Control (base behaviour, same steps with no cap continuation present): Retry now still promotes
    // the ordinary scheduled retry at once and saves no person's task_retry receipt.
    const ordinary = await seed("Retry now ordinary", { capContinuation: false, continuationStatus: "scheduled_retry" });
    const promoted = await heartbeat.retryScheduledRetryNow({ issueId: ordinary.issueId,
      actor: { actorType: "user", actorId: userId }, now });
    expect(promoted).toMatchObject({ outcome: "promoted", scheduledRetry: { runId: ordinary.runId, status: "queued" } });
    expect(await runOf(ordinary.runId)).toMatchObject({ status: "queued" });
    expect(await taskRetryWakes(ordinary.issueId)).toEqual([]);
  }, 120_000);

  it("(d) a prepared-workspace cap Retry and a configuration change on the same task do not deadlock", async () => {
    const cap = await seed("Prepared workspace deadlock", { continuationStatus: "scheduled_retry",
      preparedWorkspace: true, coordinator: "observed" });
    // Use one dedicated connection per side so the session's deadlock detector fires promptly,
    // ahead of the preservation transaction's 1s lock_timeout, and so the two paths truly run at once.
    const retryDb = createDb(temporary.connectionString, { maxConnections: 1 });
    const configDb = createDb(temporary.connectionString, { maxConnections: 1 });
    const holder = await db.$client.reserve();
    let released = false;
    try {
      await retryDb.execute(sql`set deadlock_timeout = '50ms'`);
      await configDb.execute(sql`set deadlock_timeout = '50ms'`);
      // Test-only barrier: withdrawing the cap takes the issue row and then the cap run row before
      // capStart reads work_assessments. An ACCESS EXCLUSIVE table lock parks the Retry path there
      // without touching its lock order. The configuration change then takes the coordinator row and
      // waits for the issue row. Releasing the table lock lets the Retry run reach the coordinator: a
      // cycle on the head that withdraws the cap. On base the scheduled run stays busy, the Retry
      // path never reads work_assessments and finishes; the configuration change still refuses.
      await holder`begin`;
      await holder`lock table work_assessments in access exclusive mode`;
      const settled = <T>(p: Promise<T>, done: () => void) => p.then(
        value => { done(); return { status: "fulfilled" as const, value }; },
        (reason: unknown) => { done(); return { status: "rejected" as const, reason: reason as Error }; },
      );
      let retryDone = false;
      let configDone = false;
      const retry = settled(requestTaskRetry({ db: retryDb as unknown as typeof db, companyId, issueId: cap.issueId,
        actorId: userId, actorSource: "session", idempotencyKey: randomUUID(), observedRunId: cap.runId }),
        () => { retryDone = true; });
      await waitForLockWait(db, "select 1 from pg_locks where not granted and relation = 'work_assessments'::regclass and mode = 'AccessShareLock'",
        "Retry path to block on the work_assessments barrier", () => retryDone);
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, cap.runId));
      const config = settled(parkConfigurationSupersession(configDb as unknown as typeof db, current!),
        () => { configDone = true; });
      await waitForLockWait(db, "select 1 from pg_locks where not granted and locktype = 'transactionid'",
        "configuration change to wait on the issue row held by the Retry path", () => retryDone && configDone);
      await holder`rollback`;
      released = true;
      const [retryOutcome, configOutcome] = await Promise.all([retry, config]);
      const errors = [retryOutcome, configOutcome].flatMap(outcome => outcome.status === "rejected"
        ? [errorText(outcome.reason)] : []);
      // Expected: neither side gets PostgreSQL's deadlock detection; the Retry commits and the
      // configuration change refuses the non-running cap run without aborting the Retry.
      expect(errors.filter(message => /deadlock detected|40P01/i.test(message))).toEqual([]);
      expect(retryOutcome).toMatchObject({ status: "fulfilled", value: { accepted: true } });
      expect(configOutcome).toMatchObject({ status: "fulfilled", value: "refused" });
    } finally {
      if (!released) await holder`rollback`.catch(() => undefined);
      holder.release();
      await retryDb.$client.end({ timeout: 1 });
      await configDb.$client.end({ timeout: 1 });
    }
  }, 120_000);
});

/** Wait on a PostgreSQL lock event (never a fixed sleep), or on both sides already settling.
 * The deadline is only a hang guard. */
async function waitForLockWait(db: ReturnType<typeof createDb>, query: string, label: string,
  settled: () => boolean, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (settled()) return;
    const rows = await db.execute(sql.raw(query)) as unknown as unknown[];
    if (rows.length > 0) return;
    await new Promise<void>(resolve => setImmediate(resolve));
  }
  const locks = await db.execute(sql`select pid, locktype, relation::regclass::text as relation, mode, granted from pg_locks where not granted`) as unknown as unknown[];
  const activity = await db.execute(sql`select pid, state, wait_event_type, wait_event, left(query, 140) as query from pg_stat_activity where datname = current_database()`) as unknown as unknown[];
  throw new Error(`Timed out waiting for ${label}: locks=${JSON.stringify(locks)} activity=${JSON.stringify(activity)}`);
}

/** Every message and code along a driver error's cause chain (deadlock text lives on the cause). */
function errorText(error: unknown): string {
  const parts: string[] = [];
  let current: unknown = error;
  while (current && typeof current === "object") {
    const item = current as { message?: unknown; code?: unknown; detail?: unknown; cause?: unknown };
    if (typeof item.message === "string") parts.push(item.message);
    if (typeof item.code === "string") parts.push(`code=${item.code}`);
    if (typeof item.detail === "string") parts.push(item.detail);
    current = item.cause;
  }
  if (parts.length === 0) parts.push(String(error));
  return parts.join(" | ");
}
