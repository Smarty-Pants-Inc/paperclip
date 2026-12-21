// Fork: when the server refuses a run a write for the per-run limit on writes to other tasks, and the run ends with
// its own task unfinished, Paperclip continues that task in a new run, as it does for the tool-call limit: the same
// session, a fresh count, three times in a row, then a plain reason for a person.
// Real HTTP routes with a signed agent token and a person's session, a real PostgreSQL, the real control-plane port,
// finalizer, arbiter, committer and dispatch gate; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, completionContracts, heartbeatRuns, issues, statusDecisions } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { attentionService } from "../services/attention.js";
import { filterZombieCoalesceTarget } from "../services/heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, shouldResetTaskSessionForWake } from "../services/heartbeat/run-state.js";
import { issueService } from "../services/issues.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { harnessCheckoutStatuses } from "../services/native-runtime/native-tool-call-limit.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import type { PrpStructuredRunResult, PrpTerminalState } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const LIMIT_ENV = "PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT";
const OBSERVED = "issue.cross_issue_influence_observed";
const REJECTED = "issue.cross_issue_influence_cap_rejected";
const CODE = "cross_issue_cap_reached";
const EXHAUSTED = "cross_issue_cap_continuation_exhausted";
const HINT = "The previous run reached the limit on writes to other tasks. Paperclip continued this task in a new run; "
  + "nothing is blocked. Continue the remaining writes from your own task's list. Check each target before writing, "
  + "and never repeat a write that landed.";
const PERSON_BLOCK = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the legal review of the notes." } };
// The operator's setting keeps each run short: two writes to other agents' tasks, the third refused.
const LIMIT = 2;

if (!support.supported) console.warn(`Skipping cross-issue cap continuation tests: ${support.reason}`);

describe.skipIf(!support.supported)("a run refused for the limit on writes to other tasks continues its task (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  // One person owns every company here and signs in once: sign-in is rate limited.
  const userId = randomUUID();
  let cookie = "";
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const originalLimit = process.env[LIMIT_ENV];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env[LIMIT_ENV] = String(LIMIT);
    server = await startRunnerApiTestServer({ humanSessions: true });
    await server.db.insert(authUsers).values({ id: userId, name: "Release owner", email: `${userId}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    cookie = await server.humanSession(userId);
  }, 90_000);

  afterEach(() => {
    process.env[LIMIT_ENV] = String(LIMIT);
  });

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalLimit === undefined) delete process.env[LIMIT_ENV];
    else process.env[LIMIT_ENV] = originalLimit;
  });

  /** A company with a Pi worker, a person who owns the company, and another agent whose tasks the worker updates. */
  async function world() {
    const f = await server.fixture({ disableWakeOnDemand: true });
    const db = server.db;
    const companyId = f.companyId;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [prefixSource] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const prefix = prefixSource!.identifier!.replace(/-\d+$/, "");
    let issueNumber = 10;
    const addAgent = async (name: string, heartbeat: Record<string, unknown>) => {
      const [agent] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: { provider: "pi_rpc", model: "test-model" }, runtimeConfig: { heartbeat } }).returning();
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member" });
      return agent!;
    };
    // The worker takes on-demand wakes, as its continuations are; the other agent's wakes stay off in this test.
    const worker = await addAgent("Release worker", { enabled: false });
    const peer = await addAgent("Docs owner", { enabled: false, wakeOnDemand: false });
    const addTask = async (values: Partial<typeof issues.$inferInsert>) => {
      issueNumber += 1;
      const [task] = await db.insert(issues).values({ companyId, projectId: f.projectId, issueNumber, identifier: `${prefix}-${issueNumber}`,
        title: `Task ${issueNumber}`, status: "todo", ...values }).returning();
      return task!;
    };
    // The other agent's tasks: each write to one of them counts against the worker's run.
    const targets = await Promise.all(Array.from({ length: 3 }, () => addTask({ assigneeAgentId: peer.id, title: "Update the release page" })));

    /** One task of the worker, with its completion contract and its task session. */
    const task = async (options: { claimPolicy?: boolean } = {}) => {
      const issue = await addTask({ title: "Move the release notes to the docs owners", status: "in_progress", workMode: "standard",
        assigneeAgentId: worker.id, createdByUserId: userId, responsibleUserId: userId });
      const contractId = randomUUID(), contractSha256 = `contract-${contractId}`;
      const revision = CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision;
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId: issue.id, revision: 1,
        schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "cross-issue-cap",
        risk: options.claimPolicy ? "low" : "standard", completionAuthority: options.claimPolicy ? "agent_claim_policy" : "server_arbiter",
        incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { revision, objective: "Move the release notes", criteria: [{ id: "objective", requirement: "Complete the task" }] },
        canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
      return { issueId: issue.id, contractId, contractSha256, revision, sessionId: randomUUID() };
    };
    type Task = Awaited<ReturnType<typeof task>>;

    /** The Runner starts a Pi run on the task: a new run, or the continuation Paperclip scheduled. */
    const start = async (t: Task, continuation?: string) => {
      const runId = continuation ?? randomUUID(), runnerInstanceId = randomUUID();
      const binding = { status: "running" as const, runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: t.issueId,
        nativeSessionId: t.sessionId, runnerInstanceId, completionContractId: t.contractId, completionContractSha256: t.contractSha256,
        responsibleUserId: userId, startedAt: new Date() };
      if (continuation) await db.update(heartbeatRuns).set(binding).where(eq(heartbeatRuns.id, continuation));
      else await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker.id, invocationSource: "assignment",
        triggerDetail: "system", contextSnapshot: { issueId: t.issueId, taskId: t.issueId, taskKey: t.issueId, wakeReason: "issue_assigned" },
        ...binding });
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      // The harness checkout with the statuses the heartbeat passes for this run, then the first turn's reservation.
      await issueService(db).checkout(t.issueId, worker.id, harnessCheckoutStatuses(row!.contextSnapshot as Record<string, unknown>), runId);
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
      const port = new PaperclipControlPlanePort(db, { companyId, issueId: t.issueId, runId, agentId: worker.id, sessionId: t.sessionId,
        completionContractId: t.contractId, completionContractSha256: t.contractSha256, sourceInstanceId: runnerInstanceId,
        controlPlaneSourceInstanceId: "cross-issue-cap-test" });
      await port.openRun({ identity: { companyId, agentId: worker.id, issueId: t.issueId, runId, sessionId: t.sessionId },
        backendKind: "mock", sourceInstanceId: runnerInstanceId });
      return { runId, port, token: createLocalAgentJwt(worker.id, companyId, "paperclip_runner", runId, userId)! };
    };
    type Run = Awaited<ReturnType<typeof start>>;

    /** The agent's own comment on another agent's task, through the real route. */
    const comment = async (run: Run, targetId: string) => {
      const response = await fetch(`${server.apiUrl}/api/issues/${targetId}/comments`, { method: "POST",
        headers: { Authorization: `Bearer ${run.token}`, "Content-Type": "application/json" },
        body: JSON.stringify({ body: "The release notes moved here; please update the page." }) });
      return { status: response.status, body: await response.json().catch(() => null) as Record<string, any> | null };
    };
    /** Writes to the other agent's tasks until the server refuses one. */
    const writeUntilRefused = async (run: Run) => {
      const statuses = [];
      for (const target of targets) statuses.push((await comment(run, target.id)).status);
      expect(statuses).toEqual([201, 201, 429]);
    };
    /** A person's own update on the task, through the real route. */
    const personUpdates = async (issueId: string, patch: Record<string, unknown>) => {
      const response = await fetch(`${server.apiUrl}/api/issues/${issueId}`, { method: "PATCH",
        headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify(patch) });
      expect(response.status, JSON.stringify(await response.clone().json().catch(() => null))).toBe(200);
    };

    /** The run ends: the Runner reports its result and Paperclip finalizes it. */
    const end = async (t: Task, run: Run, how: "plain reply" | "real finish" | "cancelled" = "plain reply",
      beforeFinalize?: () => Promise<void>) => {
      const result: PrpStructuredRunResult = how === "real finish"
        ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: t.revision } }
        // An agent that obeys the refusal ends its turn with a plain reply; the Runner synthesizes a done whose only
        // evidence is that reply (provider_backend.rs terminal_events).
        : { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "done", summary: "I stopped writing to other tasks; the rest is on my task.",
          completionClaim: { contractRevision: t.revision, objectiveSatisfied: true,
            criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["provider:pi_rpc:agent-message"] }], remainingWork: [] },
          evidence: [{ ref: "provider:pi_rpc:agent-message" }], verification: [], attentionRequests: [] } as PrpStructuredRunResult;
      const terminal: PrpTerminalState = how === "cancelled"
        ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "cancelled", runTerminalState: "cancelled" }
        : { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "done" };
      await run.port.completeRun({ result, terminal, turnId: `turn-${run.runId}`, callerResultId: `${run.runId}:result` });
      await db.update(heartbeatRuns).set({ status: how === "cancelled" ? "cancelled" : "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, run.runId));
      await beforeFinalize?.();
      await finalizeNativeRun({ db, runId: run.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await release(run.runId);
      return outcome(t, run.runId);
    };
    const outcome = async (t: Task, runId: string) => {
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      const retries = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)));
      const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
      return { decision: decision!, retries, issue: issue! };
    };
    const capRows = async (runId: string) => {
      const rows = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId)));
      return { observed: rows.filter(row => row.action === OBSERVED), rejected: rows.filter(row => row.action === REJECTED) };
    };
    /** The scheduler's promotion of a due continuation, through the real dispatch gate. */
    const promote = async (retry: typeof heartbeatRuns.$inferSelect) =>
      createPostgresRunDispatchAdapter(db).promoteOrCancelDueRetry({ companyId, runId: retry.id, now: retry.scheduledRetryAt! });

    /** The heartbeat's release of the task's execution when a run ends (the same drain as run completion). */
    const release = async (runId: string) => {
      const prep = createHeartbeatRunPreparation(db);
      const state = createHeartbeatRunState(db);
      const unexpected = async (): Promise<never> => { throw new Error("Unexpected escalation on release"); };
      await createWakeQueue(db, {
        resolveResponsibleUserId: input => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
          routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
          source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
        getRoutineEnv: input => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
        resolveSessionBeforeForWakeup: async input => {
          const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
          return state.resolveSessionBeforeForWakeup(agent!, input.taskKey);
        },
        wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
          shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
        recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected },
      }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    };

    /** A run that writes until it is refused, then ends with the given report. `during` acts while the run is live;
     * `beforeFinalize` acts after its result is in, before Paperclip finalizes it. */
    const cappedRun = async (t: Task, how: Parameters<typeof end>[2] = "plain reply",
      hooks: { during?: (run: Run) => Promise<void>; beforeFinalize?: () => Promise<void> } = {}) => {
      const run = await start(t);
      await writeUntilRefused(run);
      await hooks.during?.(run);
      return { run, ...await end(t, run, how, hooks.beforeFinalize) };
    };

    return { db, companyId, worker, peer, addTask, targets, task, start, comment, end, outcome, capRows, promote, cappedRun, personUpdates,
      writeUntilRefused };
  }

  it("gives a capped run exactly one continuation on its own task, with the hint and a fresh count", async () => {
    const w = await world();
    // A run that stayed under the limit is not continued.
    const quiet = await w.task();
    const under = await w.start(quiet);
    expect((await w.comment(under, w.targets[0]!.id)).status).toBe(201);
    expect((await w.end(quiet, under)).retries).toEqual([]);

    const t = await w.task();
    const { run, decision, retries, issue } = await w.cappedRun(t);
    expect((await w.capRows(run.runId)).rejected).toHaveLength(1);
    expect(decision).toMatchObject({ reasonCode: CODE, toStatus: "in_progress" });
    expect(issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    expect(retries).toHaveLength(1);
    const [retry] = retries;
    expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: CODE, scheduledRetryAttempt: 1, agentId: w.worker.id });
    const context = retry!.contextSnapshot as Record<string, unknown>;
    expect(context).toMatchObject({ issueId: t.issueId, wakeReason: CODE, livenessContinuationReason: CODE,
      livenessContinuationSourceRunId: run.runId, livenessContinuationInstruction: HINT,
      executionRetryAccounting: { crossIssueCapContinuations: 1 } });
    // The same task session: the continuation does not ask for a fresh one.
    expect(context).not.toHaveProperty("forceFreshSession");
    expect(shouldResetTaskSessionForWake(context)).toBe(false);
    // Exactly one: finalizing the same run again schedules nothing more.
    await finalizeNativeRun({ db: w.db, runId: run.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect((await w.outcome(t, run.runId)).retries).toHaveLength(1);

    // The quiet task admits the continuation; it starts on the same session with a fresh count.
    expect(await w.promote(retry!)).toMatchObject({ outcome: "promoted" });
    const next = await w.start(t, retry!.id);
    expect((await w.comment(next, w.targets[0]!.id)).status).toBe(201);
    const rows = await w.capRows(next.runId);
    expect(rows.rejected).toHaveLength(0);
    expect(rows.observed.map(row => (row.details as Record<string, unknown>).count)).toEqual([1]);
  }, 120_000);

  it("continues three times in a row, then gives a person the plain reason and no fourth run", async () => {
    const w = await world();
    const t = await w.task();
    let last = await w.cappedRun(t);
    for (const attempt of [1, 2, 3]) {
      expect(last.decision).toMatchObject({ reasonCode: CODE, toStatus: "in_progress" });
      expect(last.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: CODE, scheduledRetryAttempt: attempt }]);
      expect(await w.promote(last.retries[0]!)).toMatchObject({ outcome: "promoted" });
      const run = await w.start(t, last.retries[0]!.id);
      await w.writeUntilRefused(run);
      last = { run, ...await w.end(t, run) };
    }
    expect(last.decision).toMatchObject({ reasonCode: EXHAUSTED, toStatus: "blocked" });
    expect(last.retries).toEqual([]);
    expect(last.issue).toMatchObject({ status: "blocked", assigneeAgentId: w.worker.id, unblockDescriptor: { owner: "board",
      action: "The task needed more than 4 runs at the per-run limit on writes to other tasks. "
        + "Split it into smaller tasks, or retry it to give the agent more runs." } });
    // The same person-facing presentation as the tool-call limit: a card, and Retry to give the agent more runs.
    const feed = await attentionService(w.db).list(w.companyId, { userId, view: "all" });
    expect(feed.items.filter(item => item.sourceKind === "blocker_attention" && item.subject.id === t.issueId
      && item.dedupKey.startsWith("blocked-owner:"))).toHaveLength(1);
    expect(await taskInterruptionPresentation(w.db, last.issue)).toMatchObject({ canRetry: true, observedRunId: last.run.runId,
      userAction: "unblock" });
  }, 180_000);

  it("does not continue a run that finished its task Done, or whose task a person cancelled", async () => {
    const w = await world();
    // Control: the same capped run with a plain reply is continued.
    const control = await w.cappedRun(await w.task());
    expect(control.retries).toMatchObject([{ scheduledRetryReason: CODE }]);

    const done = await w.cappedRun(await w.task({ claimPolicy: true }), "real finish");
    expect(done.decision.reasonCode).not.toBe(CODE);
    expect(done.issue.status).toBe("done");
    expect(done.retries).toEqual([]);

    const t = await w.task();
    const cancelled = await w.cappedRun(t, "plain reply", { beforeFinalize: () => w.personUpdates(t.issueId, { status: "cancelled" }) });
    expect(cancelled.decision.reasonCode).not.toBe(CODE);
    expect(cancelled.issue.status).toBe("cancelled");
    expect(cancelled.retries).toEqual([]);
  }, 180_000);

  it.each(["a Stop on the turn", "a Stop that cancelled the run"])("does not continue a capped run after %s by a person", async stop => {
    const w = await world();
    const control = await w.cappedRun(await w.task());
    expect(control.retries).toMatchObject([{ scheduledRetryReason: CODE }]);

    const t = await w.task();
    const stopped = await w.cappedRun(t, stop === "a Stop on the turn" ? "plain reply" : "cancelled", { during: async run => {
      // What the person's Stop leaves on the live run: a confirmed Stop mark on a Pi turn, or the run's cancellation by a user.
      const mark = stop === "a Stop on the turn"
        ? { personStop: { requestedAt: new Date().toISOString(), userId } }
        : { cancelledByActorType: "user", cancelledByUserId: userId };
      await w.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` })
        .where(eq(heartbeatRuns.id, run.runId));
    } });
    expect(stopped.retries).toEqual([]);
    expect(stopped.issue.unblockDescriptor ?? null).toBeNull();
  }, 180_000);

  it("does not continue on a blocked task: not when a person blocks it during the run, nor after the continuation is scheduled", async () => {
    const w = await world();
    const t = await w.task();
    // A person makes another task block this one while the run works.
    const prerequisite = await w.addTask({ title: "Legal review of the notes", status: "todo", assigneeAgentId: w.peer.id });
    const blockedDuring = await w.cappedRun(t, "plain reply", { during: () => w.personUpdates(t.issueId, { blockedByIssueIds: [prerequisite.id] }) });
    expect(blockedDuring.decision.reasonCode).not.toBe(CODE);
    expect(blockedDuring.retries).toEqual([]);
    expect(blockedDuring.issue.status).toBe("blocked");

    const later = await w.task();
    const scheduled = await w.cappedRun(later);
    expect(scheduled.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: CODE }]);
    const retry = scheduled.retries[0]!;
    // Its checkout never takes a blocked task, which would set it in progress and clear the person's block.
    expect(harnessCheckoutStatuses(retry.contextSnapshot as Record<string, unknown>)).not.toContain("blocked");
    await w.personUpdates(later.issueId, PERSON_BLOCK);
    expect(await createPostgresRunDispatchAdapter(w.db).evaluateScheduledRetryGate({ companyId: w.companyId, runId: retry.id,
      retryReasonOverride: CODE, now: new Date() })).toMatchObject({ allowed: false, errorCode: "issue_blocked" });
    expect(await w.promote(retry)).toMatchObject({ outcome: "gate_suppressed", errorCode: "issue_blocked" });
    expect((await w.db.select().from(issues).where(eq(issues.id, later.issueId)))[0]).toMatchObject({ status: "blocked" });
  }, 180_000);
});
