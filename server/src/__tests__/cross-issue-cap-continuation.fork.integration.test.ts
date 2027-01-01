// Fork: when the server refuses a run a write for the per-run limit on writes to other tasks, and the run ends with
// its own task unfinished, Paperclip continues that task in a new run, as it does for the tool-call limit: the same
// session on Pi, a fresh count, three times in a row across both limits, then a plain reason for a person.
// Real HTTP routes with a signed agent token and a person's session, a real PostgreSQL, the real control-plane port,
// finalizer, arbiter, committer and dispatch gate; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, isNotNull, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, completionContracts, environmentLeases, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations, personStopReceipts, statusDecisions, userCompanyPreferences } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { attentionService } from "../services/attention.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, shouldResetTaskSessionForWake } from "../services/heartbeat/run-state.js";
import { issueService } from "../services/issues.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { cancelNativeSession, executePaperclipNativeSession, getNativeSessionSteeringState } from "../services/native-runtime/native-session-executor.js";
import { harnessCheckoutStatuses } from "../services/native-runtime/native-tool-call-limit.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { NativePredecessorRetirementUnprovenError } from "../services/native-runtime/predecessor-retirement.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { WorkspaceProviderFailureError } from "../services/workspace-provider-failure.js";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import type { PrpEvent, PrpStructuredRunResult, PrpTerminalState } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const LIMIT_ENV = "PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT";
const OBSERVED = "issue.cross_issue_influence_observed";
const REJECTED = "issue.cross_issue_influence_cap_rejected";
const CODE = "cross_issue_cap_reached";
const REFUSAL = "cross_issue_influence_cap_exceeded";
const TOOL_LIMIT = "pi_tool_call_limit_reached";
// The start check withdrew the continuation. For a person's Stop the run also names the person.
const STOOD_DOWN = "pi_tool_call_limit_start_refused";
type Blocker = NonNullable<PrpStructuredRunResult["blocker"]>;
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
    vi.unstubAllEnvs();
    process.env[LIMIT_ENV] = String(LIMIT);
  });

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalLimit === undefined) delete process.env[LIMIT_ENV];
    else process.env[LIMIT_ENV] = originalLimit;
  });

  /** A company with a native worker, a person who owns the company, and another agent whose tasks the worker updates. */
  async function world(driverKind = "pi_rpc") {
    const provider = driverKind === "pi_rpc" ? "pi_rpc" : "codex";
    const reply = `provider:${provider}:agent-message`;
    const f = await server.fixture({ disableWakeOnDemand: true });
    const db = server.db;
    const companyId = f.companyId;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [prefixSource] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const prefix = prefixSource!.identifier!.replace(/-\d+$/, "");
    let issueNumber = 10;
    const addAgent = async (name: string, heartbeat: Record<string, unknown>) => {
      const [agent] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: { provider, model: "test-model" }, runtimeConfig: { heartbeat } }).returning();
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

    /** The Runner starts a native run on the task: a new run, or the continuation Paperclip scheduled. */
    const start = async (t: Task, continuation?: string, afterWait = false) => {
      const runId = continuation ?? randomUUID(), runnerInstanceId = randomUUID();
      const binding = { status: "running" as const, runtimeMode: "native", driverKind, nativeIssueId: t.issueId,
        nativeSessionId: t.sessionId, runnerInstanceId, completionContractId: t.contractId, completionContractSha256: t.contractSha256,
        responsibleUserId: userId, startedAt: new Date() };
      if (continuation) await db.update(heartbeatRuns).set(binding).where(eq(heartbeatRuns.id, continuation));
      else await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker.id, invocationSource: "assignment",
        triggerDetail: "system", ...(afterWait ? { scheduledRetryReason: "workspace_busy", scheduledRetryAttempt: 1 } : {}),
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, taskKey: t.issueId,
          wakeReason: afterWait ? "workspace_busy" : "issue_assigned",
          ...(afterWait ? { executionRetryAccounting: { version: 1, failureRetries: 0, maxTurnContinuations: 0,
            toolCallLimitContinuations: 1, crossIssueCapContinuations: 2 } } : {}) },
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
      const schemaVersion = 1;
      let sourceSeq = 0;
      const append = async (event: Pick<PrpEvent, "eventType" | "payload"> & { turnId: string; itemId?: string }) => {
        sourceSeq += 1;
        expect((await port.appendEvent({
          schema: `paperclip.prp.event.v${schemaVersion}`, schemaVersion, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
          sourceEventId: `${runnerInstanceId}:${runId}:${sourceSeq}`, sourceSeq, runId, normalizedSessionId: t.sessionId,
          priority: 0, emittedAt: new Date().toISOString(), ...event,
        } as PrpEvent)).disposition).toBe("committed");
      };
      const toolLimit = (turnId = `turn-${runId}`) => append({ turnId, itemId: "limit", eventType: "provider.notice.recorded",
        payload: { schema: `paperclip.provider.notice.v${schemaVersion}`, noticeId: "limit", severity: "warning", category: TOOL_LIMIT,
          scope: "turn", recoverable: true, userActionable: true, summary: "Paperclip tool-call limit for one run reached (450)." },
      } as unknown as Parameters<typeof append>[0]);
      const turn = (eventType: "turn.started" | "turn.completed", turnId = `turn-${runId}`) =>
        append({ turnId, eventType, payload: {} } as unknown as Parameters<typeof append>[0]);
      return { runId, port, toolLimit, turn, token: createLocalAgentJwt(worker.id, companyId, "paperclip_runner", runId, userId)! };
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
    const end = async (t: Task, run: Run, how: "plain reply" | "extra evidence" | "real finish" | "failed" | "cancelled" | Blocker = "plain reply",
      beforeFinalize?: () => Promise<void>, suppressImmediateRecovery = true, afterDecision?: () => Promise<void>,
      turnId = `turn-${run.runId}`, afterResult?: () => Promise<void>) => {
      const result: PrpStructuredRunResult = typeof how === "object"
        ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked", summary: how.unblockAction, blocker: how,
          completionClaim: { contractRevision: t.revision, objectiveSatisfied: false,
            criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
            remainingWork: [{ description: "Move the remaining notes", blocksCompletion: true }] },
          evidence: [], verification: [], attentionRequests: [] }
        : how === "real finish"
        ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: t.revision } }
        // An agent that obeys the refusal ends its turn with a plain reply; the Runner synthesizes a done whose only
        // evidence is that reply (provider_backend.rs terminal_events).
        : { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "done", summary: "I stopped writing to other tasks; the rest is on my task.",
          completionClaim: { contractRevision: t.revision, objectiveSatisfied: true,
            criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [reply] }], remainingWork: [] },
          evidence: [{ ref: reply }, ...(how === "extra evidence" ? CONTROL_PLANE_CONFORMANCE_RESULT.evidence : [])],
          verification: [], attentionRequests: [] } as PrpStructuredRunResult;
      const terminal: PrpTerminalState = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: result.reportedWorkDisposition,
        ...(how === "failed" || how === "cancelled" ? { turnTerminalState: how, runTerminalState: how } : {}) };
      await run.port.completeRun({ result, terminal, turnId, callerResultId: `${run.runId}:result` });
      await afterResult?.();
      if (afterDecision) {
        await finalizeNativeRun({ db, runId: run.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
        await afterDecision();
      } else await db.update(heartbeatRuns).set({ status: terminal.runTerminalState, finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, run.runId));
      await beforeFinalize?.();
      await finalizeNativeRun({ db, runId: run.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await release(run.runId, suppressImmediateRecovery);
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
    const release = async (runId: string, suppressImmediateRecovery: boolean) => {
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
      }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery });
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

  it.each(["the sender’s chat", "a primary agent"])("keeps one refusal but no delivery for a retried message to %s", async channel => {
    const w = await world();
    const t = await w.task();
    const run = await w.start(t);
    for (const target of w.targets.slice(0, LIMIT)) expect((await w.comment(run, target.id)).status).toBe(201);

    let path = "/agents/me/chat/messages";
    if (channel === "a primary agent") {
      const recipient = randomUUID();
      await w.db.insert(authUsers).values({ id: recipient, name: "Docs editor", email: `${recipient}@fixture.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      await w.db.insert(companyMemberships).values({ companyId: w.companyId, principalType: "user", principalId: recipient,
        status: "active", membershipRole: "member" });
      await w.db.insert(userCompanyPreferences).values([
        { companyId: w.companyId, userId, primaryAgentId: w.worker.id, primaryAgentInitialized: true },
        { companyId: w.companyId, userId: recipient, primaryAgentId: w.peer.id, primaryAgentInitialized: true },
      ]);
      path = `/companies/${w.companyId}/primary-agents/${recipient}/messages`;
    }
    const body = "Please check the release page before publication.";
    const send = async () => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method: "POST",
        headers: { Authorization: `Bearer ${run.token}`, "Content-Type": "application/json" },
        body: JSON.stringify({ body, idempotencyKey: "release-page" }) });
      expect(response.status, await response.clone().text()).toBe(429);
      expect(await response.json()).toMatchObject({ details: { code: REFUSAL } });
    };
    await send();
    expect.soft((await w.capRows(run.runId)).rejected).toHaveLength(1);
    await send();
    const rows = await w.capRows(run.runId);
    expect(rows.observed).toHaveLength(LIMIT);
    expect.soft(rows.rejected).toHaveLength(1);
    expect(JSON.stringify(rows.rejected)).not.toContain(body);
    expect(await w.db.select().from(issues).where(and(eq(issues.companyId, w.companyId), isNotNull(issues.conversationAgentId)))).toEqual([]);
    expect(await w.db.select().from(issueComments).where(and(eq(issueComments.companyId, w.companyId), eq(issueComments.body, body)))).toEqual([]);
    const actions = await w.db.select({ action: activityLog.action }).from(activityLog)
      .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.runId, run.runId)));
    expect(actions.filter(row => row.action === "issue.comment_added")).toHaveLength(LIMIT);
    expect(actions).not.toContainEqual({ action: "issue.conversation_opened" });
    const result = await w.end(t, run);
    expect.soft(result.decision.reasonCode).toBe(CODE);
    expect(result.retries).toMatchObject([{ scheduledRetryReason: CODE }]);
  }, 120_000);

  it.each(["both", "writes"])("stops after three mixed continuations when the last run hits %s", async last => {
    const w = await world();
    const t = await w.task();
    let run = await w.start(t);
    for (const limit of ["writes", "both", "tools"]) {
      if (limit !== "tools") await w.writeUntilRefused(run);
      if (limit !== "writes") await run.toolLimit();
      const result = await w.end(t, run);
      const reason = limit === "writes" ? CODE : TOOL_LIMIT;
      expect(result.decision.reasonCode).toBe(reason);
      expect(result.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: reason }]);
      const [next] = result.retries;
      expect(await w.promote(next!)).toMatchObject({ outcome: "promoted" });
      run = await w.start(t, next!.id);
    }
    await w.writeUntilRefused(run);
    if (last === "both") await run.toolLimit();
    const result = await w.end(t, run);
    expect.soft(result.decision.reasonCode).toBe(last === "both" ? "pi_tool_call_limit_continuation_exhausted" : EXHAUSTED);
    expect.soft(result.issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
      action: "The task needed more than 4 runs in a row at the per-run limits on tool calls and on writes to other tasks. "
        + `The last run reached the ${last === "both" ? "tool-call limit" : "limit on writes to other tasks"}. `
        + "Split it into smaller tasks, or retry it to give the agent more runs." } });
    expect(result.retries.map(row => row.scheduledRetryReason)).toEqual([]);
  }, 180_000);

  it("keeps the mixed limit across a workspace wait", async () => {
    const w = await world();
    const t = await w.task();
    const run = await w.start(t, undefined, true);
    await w.writeUntilRefused(run);
    const result = await w.end(t, run);
    expect(result.decision.reasonCode).toBe(EXHAUSTED);
    expect(result.retries).toEqual([]);
  }, 120_000);

  it("does not treat a report with additional evidence as the Runner's plain reply", async () => {
    const w = await world();
    const result = await w.cappedRun(await w.task(), "extra evidence");
    expect(result.decision.reasonCode).not.toBe(CODE);
    expect(result.retries).toEqual([]);
  }, 120_000);

  it("keeps an unrelated current-track block after a refusal", async () => {
    const w = await world();
    const result = await w.cappedRun(await w.task(), { owner: { kind: "agent", name: w.worker.name },
      scope: "current_track", reasonCode: "waiting_for_documents", unblockAction: "Review the missing release notes." });
    expect(result.decision.reasonCode).toBe("current_track_blocker_waiting");
    expect(result.retries).toEqual([]);
  }, 120_000);

  it.each([REFUSAL, CODE])("continues a system block that names %s", async reasonCode => {
    const w = await world();
    const result = await w.cappedRun(await w.task(), { owner: { kind: "system", name: "Runtime" }, scope: "task_wide", reasonCode,
      unblockAction: "Continue the remaining writes in a new run." });
    expect(result.decision.reasonCode).toBe(CODE);
    expect(result.retries).toMatchObject([{ scheduledRetryReason: CODE }]);
  }, 120_000);

  it.each([false, true])("continues the agent's own block at the limit, but waits for a person if its name no longer resolves (renamed: %s)", async renamed => {
    const w = await world();
    const result = await w.cappedRun(await w.task(), { owner: { kind: "agent", name: w.worker.name }, scope: "task_wide", reasonCode: REFUSAL,
      unblockAction: "Continue the remaining writes in a new run." }, { beforeFinalize: async () => {
      if (renamed) await w.db.update(agents).set({ name: "Release desk" }).where(eq(agents.id, w.worker.id));
    } });
    if (!renamed) {
      expect(result.decision.reasonCode).toBe(CODE);
      expect(result.retries).toMatchObject([{ scheduledRetryReason: CODE }]);
      return;
    }
    expect.soft(result.decision.reasonCode).toBe("task_wide_blocker_bound");
    expect.soft(result.issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    expect(result.retries).toEqual([]);
  }, 120_000);

  it.each(["failed", "cancelled"] as const)("keeps the ordinary %s decision after a refusal", async state => {
    const w = await world();
    const t = await w.task();
    const run = await w.start(t, undefined, state === "failed");
    await w.writeUntilRefused(run);
    const result = await w.end(t, run, state);
    expect(result.decision.reasonCode).toBe(state === "failed" ? "run_failed_partial_evidence_preserved" : "cancellation_run_only");
    expect(result.retries).toEqual([]);
    if (state === "failed") {
      const [wake] = await w.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, w.companyId),
        eq(agentWakeupRequests.idempotencyKey, `native-status:${result.decision.id}:retry`)));
      expect(wake?.payload).toMatchObject({ retryCause: "native_run_failed", _paperclipWakeContext: {
        executionRetryAccounting: { toolCallLimitContinuations: 1, crossIssueCapContinuations: 2 } } });
    }
  }, 120_000);

  it("keeps both counts on immediate recovery of a failed continuation", async () => {
    const w = await world();
    const t = await w.task();
    const run = await w.start(t, undefined, true);
    // No write on the failed turn. Its saved retry owns the next step, so the release creates no
    // recovery run beside it. The server's pass brings that retry, and its run also needs the spent budget.
    const failed = await w.end(t, run, "failed", undefined, false);
    expect(failed.decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
    expect(failed.retries).toEqual([]);
    // The agent is busy with another task, so that run waits in line.
    await w.db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 1 } } }).where(eq(agents.id, w.worker.id));
    await w.start(await w.task());
    await heartbeatService(w.db).dispatchPendingNativeStatusWakeups({ companyId: w.companyId });
    const waiting = await w.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "queued")));
    expect(waiting).toMatchObject([{ contextSnapshot: { executionRetryAccounting: { toolCallLimitContinuations: 1, crossIssueCapContinuations: 2 } } }]);
    const recovery = await w.start(t, waiting[0]!.id);
    await w.writeUntilRefused(recovery);
    const result = await w.end(t, recovery);
    expect(result.decision.reasonCode).toBe(EXHAUSTED);
    expect(result.retries).toEqual([]);
  }, 120_000);

  it("saves a session-neutral retry and effect for a driver that starts fresh", async () => {
    const w = await world("codex_app_server");
    const { decision, retries } = await w.cappedRun(await w.task());
    expect(retries).toMatchObject([{ scheduledRetryReason: CODE, contextSnapshot: {
      forceFreshSession: true, livenessContinuationInstruction: HINT } }]);
    expect.soft(retries[0]!.error).toBe("The run reached its per-run limit on writes to other tasks. Paperclip continues the task in a new run.");
    expect(decision.decisionJson.effects).toMatchObject([{ kind: "schedule_retry", cause: CODE, summary: "Continue the task in a new run." }]);
  }, 120_000);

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
    // The task waits for the person's next input. The assigned-work sweep reads that wait from this reason.
    expect(stopped.decision.reasonCode).toBe(stop === "a Stop on the turn" ? "response_wake_waiting_for_input" : "cancellation_run_only");
    expect(stopped.issue.unblockDescriptor ?? null).toBeNull();
  }, 180_000);

  async function expectStopped(w: Awaited<ReturnType<typeof world>>, t: Awaited<ReturnType<typeof w.task>>, state = "waiting_for_user") {
    const { db, companyId } = w;
    const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeatService(db).wakeup, now: () => new Date(Date.now() + 600_000) });
    const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
    expect.soft(await taskInterruptionPresentation(db, issue!)).toMatchObject(state === "waiting_for_user"
      ? { state, responsibility: "user", userAction: null, canRetry: true, stoppedContinuation: { userId } }
      : { state, canRetry: false });
    expect.soft(await sweep.checkIssue({ companyId, issueId: t.issueId })).toMatchObject({ verdict: { reason: "user_stop" } });
  }

  it("honours a person's Stop on the cap source after its decision but before settlement", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const w = await world(), t = await w.task(), source = await w.start(t);
    const { db, companyId } = w;
    await w.writeUntilRefused(source);
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.runId)));
    const finished = await w.end(t, source, "plain reply", undefined, true, async () => {
      const committed = await w.outcome(t, source.runId);
      expect(committed.decision.reasonCode).toBe(CODE);
      expect(committed.retries).toMatchObject([{ status: "scheduled_retry" }]);
      const response = await fetch(`${server.apiUrl}/api/heartbeat-runs/${source.runId}/cancel`, { method: "POST",
        headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" }, body: "{}" });
      expect(response.status).toBe(200);
      const [stopped] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.runId)));
      expect(stopped).toMatchObject({ status: "running", resultJson: { personStop: { userId }, personStopPresses: [{ target: "finalization" }] } });
    });
    expect.soft(await w.promote(finished.retries[0]!)).toMatchObject({ outcome: "gate_suppressed", errorCode: STOOD_DOWN });
    const after = await w.outcome(t, source.runId);
    expect.soft(after.retries).toMatchObject([{ status: "cancelled", startedAt: null }]);
    expect.soft(after.issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    await expectStopped(w, t);

    // The Stop belongs to the automatic continuation, not the person's next message.
    vi.unstubAllEnvs();
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, w.worker.id));
    const response = await fetch(`${server.apiUrl}/api/issues/${t.issueId}/comments`, { method: "POST",
      headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" },
      body: JSON.stringify({ body: "Please finish the remaining work now." }) });
    expect(response.status).toBe(201);
    const comment = await response.json() as { id: string };
    await expect.poll(async () => db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, t.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${comment.id}`)), { timeout: 30_000 }).toEqual([{ status: "succeeded" }]);
  }, 120_000);

  type World = Awaited<ReturnType<typeof world>>;
  type Task = Awaited<ReturnType<World["task"]>>;
  type Run = Awaited<ReturnType<World["start"]>>;
  const limits = ["writes to other tasks", "tool calls"] as const, serverCounts = ["one process", "several processes"] as const;
  const eachServer = limits.flatMap(limit => serverCounts.map(count => [limit, count] as const));
  const processes = (count: string) => vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", count === "several processes" ? "true" : "");
  const person = { "Content-Type": "application/json" };
  const asPerson = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { ...person, Cookie: cookie, Origin: server.apiUrl },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json().catch(() => null) as any };
  };
  async function pageInterruption(t: Task) {
    const detail = await asPerson(`/issues/${t.issueId}`);
    expect(detail.status).toBe(200);
    return detail.body.interruption;
  }
  const pressStop = (runId: string) => asPerson(`/heartbeat-runs/${runId}/cancel`, "POST", {});
  const readRun = async (w: World, runId: string) =>
    (await w.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.id, runId))))[0]!;

  /** A Pi run that reached the limit in a turn that is still open. */
  async function atLimit(w: World, t: Task, limit: string, continuation?: string) {
    const run = await w.start(t, continuation);
    await w.db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } })
      .where(eq(heartbeatRuns.id, run.runId));
    await run.turn("turn.started");
    if (limit === "tool calls") await run.toolLimit();
    else await w.writeUntilRefused(run);
    return run;
  }
  /** The scheduler takes up what the server planned behind the run, as it does when a continuation is due. */
  async function continuations(w: World, t: Task, run: Run) {
    for (const retry of (await w.outcome(t, run.runId)).retries) if (retry.status === "scheduled_retry") await w.promote(retry);
    return (await w.outcome(t, run.runId)).retries;
  }
  /** Nothing goes on by itself: no planned run is left or starts, the page waits for the person, and the sweep stands down. */
  async function expectNoContinuation(w: World, t: Task, run: Run, state = "waiting_for_user") {
    const planned = await continuations(w, t, run);
    expect.soft(planned.filter(retry => retry.status !== "cancelled" || retry.startedAt)).toEqual([]);
    expect.soft((await w.outcome(t, run.runId)).issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    await expectStopped(w, t, state);
  }
  /** Presses Stop while the run's row is held, and ends the run before the server gets to it. */
  async function pressAsRunEnds(w: World, runId: string, status = "succeeded") {
    let release = () => {}, held = () => {};
    const pressed = new Promise<void>(resolve => { release = resolve; });
    const locked = new Promise<void>(resolve => { held = resolve; });
    const ending = w.db.transaction(async tx => {
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
      held();
      await pressed;
      await tx.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    });
    await locked;
    const answer = pressStop(runId);
    await expect.poll(async () => (await w.db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks where not granted`))[0]!.waiting,
      { timeout: 15_000 }).toBeGreaterThan(0);
    release();
    await ending;
    return answer;
  }

  // The turn is over by itself, so there is nothing to interrupt. The run still runs, and the task must not go on.
  it.each(eachServer.flatMap(([limit, count]) => ["after the turn", "as the turn ends", "as the run ends"]
    .filter(moment => moment !== "as the turn ends" || count === "several processes").map(moment => [moment, limit, count] as const)))(
    "a Stop %s cancels the continuation at the limit on %s (%s)", async (moment, limit, count) => {
      processes(count);
      const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
      let answer: ReturnType<typeof pressStop> | undefined;
      if (moment === "as the turn ends") {
        answer = pressStop(run.runId);
        await expect.poll(async () => (await readRun(w, run.runId)).resultJson?.personStopAttempts, { timeout: 15_000 }).toMatchObject([{ state: "pending" }]);
      }
      await run.turn("turn.completed");
      if (moment === "after the turn") await (answer = pressStop(run.runId));
      expect((await readRun(w, run.runId)).status).toBe("running");
      const ended = await w.end(t, run, "plain reply", undefined, true, async () => {
        if (moment === "as the run ends") answer = pressAsRunEnds(w, run.runId);
        await answer;
      });
      expect((await answer)!.status).toBe(200);
      expect(ended.decision.reasonCode).toBe(limit === "tool calls" ? TOOL_LIMIT : CODE);
      // The turn itself is unchanged: its result stands, and the press is not shown as an interrupt.
      const source = await readRun(w, run.runId);
      expect(source.status).toBe("succeeded");
      expect(source.resultJson).not.toHaveProperty("personStop");
      // The continuation might already be cancelled, or its start check may still have to cancel it.
      if (moment === "as the run ends") expect(ended.retries).toMatchObject([{ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } }]);
      await expectNoContinuation(w, t, run);
    }, 120_000);

  it.each(eachServer)("a Stop after an earlier turn does not cancel what a later turn plans at the limit on %s (%s)", async (limit, count) => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    expect((await pressStop(run.runId)).status).toBe(200);
    const later = `turn-${run.runId}-later`;
    await run.turn("turn.started", later);
    if (limit === "tool calls") await run.toolLimit(later);
    await run.turn("turn.completed", later);
    const result = await w.end(t, run, "plain reply", undefined, true, undefined, later);
    expect(result.retries).toHaveLength(1);
    expect(await continuations(w, t, run)).toMatchObject([{ status: "queued" }]);
  }, 120_000);

  it.each(eachServer.flatMap(([limit, count]) => ["after the turn", "once the continuation is planned", "as the run ends"].map(moment => [moment, limit, count] as const)))(
    "a person's waiting message still goes on after a Stop %s at the limit on %s (%s)", async (moment, limit, count) => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    const message = await asPerson(`/issues/${t.issueId}/comments`, "POST", { body: "Please also update the changelog." });
    expect(message.status).toBe(201);
    await run.turn("turn.completed");
    const press = async () => {
      const reply = moment === "as the run ends" ? await pressAsRunEnds(w, run.runId) : await pressStop(run.runId);
      expect(reply.status).toBe(200);
    };
    if (moment === "after the turn") await press();
    await w.end(t, run, "plain reply", undefined, true, moment === "after the turn" ? undefined : press);
    const planned = await continuations(w, t, run);
    expect((await pageInterruption(t))?.stoppedContinuation).toBeUndefined();
    // The worker that a cancelled continuation notifies: it delivers the messages that wait on the task.
    await heartbeatService(w.db).resumeDeferredExecutionReceipts({ companyId: w.companyId });
    const [next] = await w.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.issueId, t.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${message.body.id}`));
    expect(next).toBeDefined();
    expect(["queued", "running"]).toContain(next!.status);
    expect(planned.filter(retry => retry.id !== next!.id && (retry.status !== "cancelled" || retry.startedAt))).toEqual([]);
  }, 120_000);

  it.each(serverCounts)("a Stop keeps the timer that the run itself set (%s)", async count => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, "tool calls");
    const nextCheckAt = new Date(Date.now() + 3_600_000).toISOString();
    const set = await fetch(`${server.apiUrl}/api/issues/${t.issueId}`, { method: "PATCH", headers: { ...person, Authorization: `Bearer ${run.token}` },
      body: JSON.stringify({ executionPolicy: { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt, notes: "Look at the release page again.", scheduledBy: "assignee" } } }) });
    expect(set.status, await set.clone().text()).toBe(200);
    await run.turn("turn.completed");
    expect((await pressStop(run.runId)).status).toBe(200);
    const { issue } = await w.end(t, run);
    expect(issue).toMatchObject({ monitorNextCheckAt: new Date(nextCheckAt), monitorNotes: "Look at the release page again." });
    expect((await continuations(w, t, run)).filter(retry => retry.status !== "cancelled" || retry.startedAt)).toEqual([]);
    expect((await w.outcome(t, run.runId)).issue).toMatchObject({ monitorNextCheckAt: new Date(nextCheckAt) });
  }, 120_000);

  it.each(serverCounts)("a Stop while the accepted answer is still being saved lets the save finish, and the next message goes on in the same conversation (%s)", async count => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, "tool calls");
    await run.turn("turn.completed");
    // The answer is accepted; the finalizer, which waits for the saved files, has not run yet.
    const { issue } = await w.end(t, run, "plain reply", undefined, true, undefined, undefined, async () => {
      expect((await pressStop(run.runId)).status).toBe(200);
      expect((await readRun(w, run.runId))).toMatchObject({ status: "running", resultJson: { personStop: { userId } } });
    });
    const [saved] = await w.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.runId));
    expect(saved).toMatchObject({ phase: "committed", resultId: expect.any(String) });
    expect((await readRun(w, run.runId)).status).toBe("succeeded");
    expect(issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    await expectNoContinuation(w, t, run, "resolved");
    const message = await asPerson(`/issues/${t.issueId}/comments`, "POST", { body: "Please finish the remaining notes." });
    expect(message.status).toBe(201);
    const next = async () => w.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.issueId, t.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${message.body.id}`));
    await expect.poll(async () => (await next()).length, { timeout: 15_000 }).toBe(1);
    expect(shouldResetTaskSessionForWake((await next())[0]!.contextSnapshot as Record<string, unknown>)).toBe(false);
  }, 120_000);

  it.each(eachServer.flatMap(([limit, count]) => ["is scheduled", "waits in line"].map(stage => [stage, limit, count] as const)))(
    "a Stop on a run that has already ended is for its continuation that %s, at the limit on %s (%s)", async (stage, limit, count) => {
      processes(count);
      const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
      await run.turn("turn.completed");
      const [planned] = (await w.end(t, run)).retries;
      expect(planned).toMatchObject({ status: "scheduled_retry" });
      if (stage === "waits in line") expect(await w.promote(planned!)).toMatchObject({ outcome: "promoted" });
      const before = (await readRun(w, run.runId)).resultJson;
      expect((await pressStop(run.runId)).status).toBe(200);
      expect((await readRun(w, run.runId)).resultJson, "a finished run's result stays as it was").toEqual(before);
      if (stage === "waits in line") expect(await createPostgresRunDispatchAdapter(w.db).cancelStaleQueuedRun({ companyId: w.companyId,
        runId: planned!.id, expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled", errorCode: STOOD_DOWN });
      expect(await readRun(w, planned!.id)).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
      await expectNoContinuation(w, t, run);
    }, 120_000);

  // A provider other than Pi has no Stop of one turn: Stop cancels the whole run. After the accepted result there is nothing to cancel.
  it.each(serverCounts.flatMap(count => ["without a request id", "with a request id"].map(id => [id, count] as const)))(
    "a Stop %s on another provider's run that has just finished cancels its continuation (%s)", async (id, count) => {
      processes(count);
      const w = await world("codex_app_server"), t = await w.task(), run = await w.start(t);
      await w.writeUntilRefused(run);
      const { retries } = await w.end(t, run, "plain reply", undefined, true, async () => {
        const press = await asPerson(`/heartbeat-runs/${run.runId}/cancel`, "POST", id === "with a request id" ? { cancellationRequestId: randomUUID() } : {});
        expect(press.status).toBe(200);
      });
      expect(retries).toMatchObject([{ scheduledRetryReason: CODE }]);
      const source = await readRun(w, run.runId);
      expect(source.status).toBe("succeeded");
      expect(source.resultJson).not.toHaveProperty("executionCancellation");
      await expectNoContinuation(w, t, run);
    }, 120_000);

  /** The continuation's start fails only because the previous run's Runner on the reused box cannot be retired. The server
   * then plans a second try on a fresh box. Returns the failed first attempt and that second try. */
  async function failFirstStart(w: World, t: Task, run: Run, options: { duringStart?: () => Promise<void>; cause?: Error } = {}) {
    const [first] = (await w.outcome(t, run.runId)).retries, { db, companyId } = w;
    expect(first).toMatchObject({ status: "scheduled_retry" });
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "anthropic/claude-opus-5-5" } }).where(eq(agents.id, w.worker.id));
    const box = { companyId, issueId: t.issueId, provider: "sandbox", leasePolicy: "reuse_by_environment", providerLeaseId: `box-${first!.id}` };
    await db.insert(environmentLeases).values({ ...box, heartbeatRunId: run.runId, status: "retained", cleanupStatus: "success" });
    expect(await w.promote(first!)).toMatchObject({ outcome: "promoted" });
    // Only the Stop's path depends on the number of processes. This process makes the start itself.
    const setting = process.env.PAPERCLIP_CROSS_PROCESS_WORK ?? "";
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    const starting = heartbeatService(db, {
      beforeRunAttempt: async id => {
        await db.insert(environmentLeases).values({ ...box, heartbeatRunId: id, status: "active" });
        await options.duringStart?.();
      },
      nativeSessionBackendFactory: () => {
        throw new NativePredecessorRetirementUnprovenError(run.runId, box.providerLeaseId, options.cause ?? new Error("the transfer was refused"));
      } });
    await starting.resumeQueuedRunsForAgent(companyId, w.worker.id);
    await starting.drainActiveRunExecutions();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", setting);
    expect(await readRun(w, first!.id)).toMatchObject({ status: "failed", resultJson: { predecessorRetirementFallback: { providerWorkStarted: false } } });
    // The box's provider has settled the failed start's hold on it; this fixture has no provider.
    await db.update(environmentLeases).set({ status: "retained", cleanupStatus: "success" }).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, first!.id)));
    return first!;
  }
  async function secondTry(w: World, t: Task, run: Run, cause?: Error) {
    const first = await failFirstStart(w, t, run, { cause }), [second] = (await w.outcome(t, first.id)).retries;
    expect(second).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "interrupted_preparation", retryOfRunId: first.id });
    return { first, second: second! };
  }

  const providerRefusal = () => new WorkspaceProviderFailureError({ kind: "provider", retryable: false, message: "The provider refused the save." });
  const doubleFailure = "the source, as soon as both retirement and the workspace provider have failed";

  // The first start fails, and its second try is not saved yet. A Stop that is answered 200 in that time must last.
  it.each(eachServer.flatMap(([limit, count]) => ["the source, while the first start is opening", "the source, as soon as the first start has failed",
    doubleFailure, "the source, before the second try is saved",
    "the failed first attempt, before the second try is saved"].map(moment => [moment, limit, count] as const)))(
    "a Stop on %s ends the second try at the limit on %s (%s)", async (moment, limit, count) => {
      processes(count);
      const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
      await run.turn("turn.completed");
      const [planned] = (await w.end(t, run)).retries;
      let answer: Awaited<ReturnType<typeof pressStop>> | undefined, pressed = false;
      let atPress: Awaited<ReturnType<typeof readRun>> | undefined;
      const press = async () => {
        pressed = true; // The press has transactions of its own.
        if (moment === doubleFailure) atPress = await readRun(w, planned!.id);
        const setting = process.env.PAPERCLIP_CROSS_PROCESS_WORK ?? "";
        processes(count);
        answer = await pressStop(moment.startsWith("the source") ? run.runId : planned!.id);
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", setting);
      };
      const transact = w.db.transaction;
      // The scheduler asks whether the failed start may have a second try, and saves that try in its next transaction.
      if (!moment.endsWith("is opening")) w.db.transaction = (async (...args: Parameters<typeof transact>) => {
        const value: unknown = await transact.apply(w.db, args);
        if (!pressed && (value === false || moment.endsWith("failed")) && (await readRun(w, planned!.id)).status === "failed") await press();
        return value;
      }) as typeof transact;
      try {
        await failFirstStart(w, t, run, { duringStart: moment.endsWith("is opening") ? press : undefined,
          cause: moment === doubleFailure ? providerRefusal() : undefined });
      } finally { w.db.transaction = transact; }
      expect(answer).toMatchObject({ status: 200 });
      if (moment === doubleFailure) {
        expect(atPress).toMatchObject({ status: "failed", errorCode: "workspace_provider_failed" });
        expect(atPress!.resultJson?.predecessorRetirementFallback).toBeUndefined();
      }
      expect.soft((await readRun(w, planned!.id)).resultJson).toMatchObject({ sourceRunStop: { userId } });
      // The second try may be saved. Its own start check ends it, and the task waits for the person.
      const tries = (await w.outcome(t, planned!.id)).retries;
      for (const next of tries) if (next.status === "scheduled_retry") await w.promote(next);
      expect((await w.outcome(t, planned!.id)).retries).toMatchObject([{ status: "cancelled", startedAt: null, errorCode: STOOD_DOWN,
        resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } }]);
      expect((await w.outcome(t, run.runId)).issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
      await expectStopped(w, t);
      const message = await asPerson(`/issues/${t.issueId}/comments`, "POST", { body: "Please finish the remaining notes." });
      expect(message.status).toBe(201);
      await expect.poll(async () => (await w.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        eq(heartbeatRuns.issueId, t.issueId), sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${message.body.id}`))).length, { timeout: 15_000 }).toBe(1);
    }, 120_000);

  it.each(limits)("without Stop, the second try starts after both retirement and the workspace provider fail at the limit on %s", async limit => {
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    await w.end(t, run);
    const { first, second } = await secondTry(w, t, run, providerRefusal());
    expect(await readRun(w, first.id)).toMatchObject({ status: "failed", errorCode: "workspace_provider_failed" });
    expect(await w.promote(second)).toMatchObject({ outcome: "promoted" });
    const next = await w.start(t, second.id);
    await next.turn("turn.started");
    expect((await w.comment(next, w.targets[0]!.id)).status).toBe(201);
  }, 120_000);

  it.each(limits)("a missed Stop that an earlier version answered, with a receipt and no press, plans nothing at the limit on %s", async limit => {
    processes("one process");
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    await w.db.insert(personStopReceipts).values({ runId: run.runId });
    expect((await continuations(w, t, (await w.end(t, run), run))).filter(retry => retry.status !== "cancelled" || retry.startedAt)).toEqual([]);
  }, 120_000);

  it.each(limits)("a missed Stop whose answer is late does not cancel what a later turn plans at the limit on %s", async limit => {
    processes("several processes");
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    let release = () => {}, admitted = () => {};
    const late = new Promise<void>(resolve => { release = resolve; }), recorded = new Promise<void>(resolve => { admitted = resolve; });
    const transact = w.db.transaction;
    w.db.transaction = (async (...args: Parameters<typeof transact>) => {
      const value: unknown = await transact.apply(w.db, args);
      if ((value as { kind?: string } | undefined)?.kind === "no_op") { admitted(); await late; }
      return value;
    }) as typeof transact;
    const answer = pressStop(run.runId);
    try {
      await recorded;
      const later = `turn-${run.runId}-later`;
      await run.turn("turn.started", later);
      if (limit === "tool calls") await run.toolLimit(later);
      await run.turn("turn.completed", later);
      expect((await w.end(t, run, "plain reply", undefined, true, undefined, later)).retries).toMatchObject([{ status: "scheduled_retry" }]);
    } finally { release(); w.db.transaction = transact; }
    expect((await answer).status).toBe(200);
    expect(await continuations(w, t, run)).toMatchObject([{ status: "queued" }]);
  }, 120_000);

  it.each(eachServer)("a second try after a failed start keeps the count of continuations at the limit on %s (%s)", async (limit, count) => {
    processes(count);
    const w = await world(), t = await w.task();
    let run = await atLimit(w, t, limit);
    // Each of the three continuations needs a second try. None of them counts, and none starts the count over.
    for (const attempt of [1, 2, 3]) {
      await run.turn("turn.completed");
      const ended = await w.end(t, run);
      expect(ended.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: limit === "tool calls" ? TOOL_LIMIT : CODE,
        scheduledRetryAttempt: attempt }]);
      const { second } = await secondTry(w, t, run);
      expect(await w.promote(second)).toMatchObject({ outcome: "promoted" });
      run = await atLimit(w, t, limit, second.id);
    }
    await run.turn("turn.completed");
    const last = await w.end(t, run);
    expect(last.decision.reasonCode).toBe(limit === "tool calls" ? "pi_tool_call_limit_continuation_exhausted" : EXHAUSTED);
    expect(last.retries).toEqual([]);
    expect(last.issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
  }, 240_000);

  it.each(eachServer.flatMap(([limit, count]) => ["the run that reached the limit", "the failed first attempt"].map(target => [target, limit, count] as const)))(
    "a Stop on %s cancels the second try, and the person goes on, at the limit on %s (%s)", async (target, limit, count) => {
      processes(count);
      const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
      await run.turn("turn.completed");
      await w.end(t, run);
      const { first, second } = await secondTry(w, t, run);
      // The real route, pressed as the run ends. The fixture sets the run back to running for that moment.
      const stopped = target === "the failed first attempt" ? first.id : run.runId, ended = (await readRun(w, stopped)).status;
      await w.db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, stopped));
      expect((await pressAsRunEnds(w, stopped, ended)).status).toBe(200);
      // The Stop takes the direct successor of a finished run back at once. The second try is not the source's: its start check ends it.
      const direct = target === "the failed first attempt";
      expect(await w.promote(second)).toMatchObject(direct ? { outcome: "not_promoted" } : { outcome: "gate_suppressed", errorCode: STOOD_DOWN });
      expect(await readRun(w, second.id)).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
      await expectStopped(w, t);
      const message = await asPerson(`/issues/${t.issueId}/comments`, "POST", { body: "Please finish the remaining notes." });
      expect(message.status).toBe(201);
      await expect.poll(async () => (await w.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.companyId),
        eq(heartbeatRuns.issueId, t.issueId), sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${message.body.id}`))).length, { timeout: 15_000 }).toBe(1);
    }, 120_000);

  /** The run's turn is live in this process, in the real executor. The provider session is the process boundary, and it is
   * scripted: an interrupt fails, but only once `ending` is over. */
  async function withFailingInterrupt(w: World, t: Task, run: Run, ending: () => Promise<void>) {
    const { db, companyId } = w, source = await readRun(w, run.runId), turnId = `turn-${run.runId}`;
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.id, t.contractId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: w.worker.id, issueId: t.issueId, runId: run.runId, executionWorkspaceId: run.runId },
      provider: { kind: "pi_rpc", model: "paperclip/agent-default" },
      task: { identifier: t.issueId, title: "Move the release notes", description: null, prompt: "Go on.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: t.sessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: contract!.contractJson } as unknown as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const identity = { companyId, agentId: w.worker.id, issueId: t.issueId, runId: run.runId, sessionId: t.sessionId };
    let release = () => {}, started = false;
    const over = new Promise<void>(resolve => { release = resolve; });
    const capabilities = { steering: true, goals: false, threadLineage: false } as never;
    const backend: NativeSessionBackend = { descriptor: async () => ({ kind: "runner", name: "scripted", version: "1", capabilities }),
      openSession: async () => ({ identity: () => identity, capabilities: async () => capabilities,
        events: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => { await over; return { done: true as const, value: undefined }; } }) }) as never,
        startTurn: async () => { started = true; return { turnId }; }, steer: async () => {},
        interrupt: async () => { await ending(); throw new Error("the provider did not take the interrupt"); },
        snapshot: async () => ({ identity, sessionId: t.sessionId, backendKind: "mock" as const, activeTurnId: turnId }),
        result: async () => { await over; return null; }, cancel: () => ({ settled: Promise.resolve() }), close: async () => { release(); } }) as never };
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'firstTurnDispatchCommitted'` }).where(eq(heartbeatRuns.id, run.runId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: t.issueId, runId: run.runId, phase: "observed" }).onConflictDoNothing();
    const running = executePaperclipNativeSession({ db, execution, runnerInstanceId: source.runnerInstanceId!, backend }).catch((error: unknown) => error);
    await expect.poll(() => started, { timeout: 15_000 }).toBe(true).catch(async error => { release(); throw new Error(`the turn did not start: ${String(await running)}`, { cause: error }); });
    await expect.poll(async () => (await getNativeSessionSteeringState(run.runId)).activeTurnId, { timeout: 15_000 }).toBe(turnId);
    return async () => { await cancelNativeSession(run.runId, "test over").catch(() => undefined); release(); await running; };
  }

  it.each(["at the tool-call limit", "with no limit reached"])(
    "a Stop whose interrupt fails while the run ends as failed %s", async kind => {
      processes("one process");
      const w = await world(), t = await w.task(), run = await w.start(t), { db, companyId } = w;
      await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, run.runId));
      let ended: Awaited<ReturnType<World["end"]>> | undefined;
      const finish = await withFailingInterrupt(w, t, run, async () => {
        // The turn fails by itself while the interrupt is on its way. Its finalizer runs in the server that held the lease.
        await run.turn("turn.started");
        if (kind === "at the tool-call limit") await run.toolLimit();
        await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, run.runId));
        ended = await w.end(t, run, "failed");
      });
      try {
        expect((await pressStop(run.runId)).status).toBe(200);
      } finally { await finish(); }
      expect(await readRun(w, run.runId)).toMatchObject({ status: "failed" });
      if (kind === "at the tool-call limit") {
        expect(ended!.retries).toMatchObject([{ scheduledRetryReason: TOOL_LIMIT }]);
        // The finalizer took it back as the run ended. The page promises no further attempt.
        expect((await w.outcome(t, run.runId)).retries).toMatchObject([{ status: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } }]);
        await expectNoContinuation(w, t, run);
        return;
      }
      expect(ended!.decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.idempotencyKey, `native-status:${ended!.decision.id}:retry`)));
      expect(wakes).toMatchObject([{ status: "queued", error: null }]);
    }, 120_000);

  async function retryStoppedRun(w: World, t: Task, observedRunId: string) {
    await w.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
      args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, w.worker.id));
    const retry = await asPerson(`/issues/${t.issueId}/retry`, "POST", { observedRunId, idempotencyKey: randomUUID() });
    expect(retry).toMatchObject({ status: 202, body: { accepted: true, stale: false } });
    await expect.poll(async () => w.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.issueId, t.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'task_retry'`)), { timeout: 30_000 }).toEqual([{ status: "succeeded" }]);
  }

  it.each(eachServer)("a Stop on the queued continuation itself offers Retry at the limit on %s (%s)", async (limit, count) => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    const [planned] = (await w.end(t, run)).retries;
    expect(await w.promote(planned!)).toMatchObject({ outcome: "promoted" });
    expect(await pressStop(planned!.id)).toMatchObject({ status: 200, body: { id: planned!.id, status: "cancelled" } });

    const detail = await asPerson(`/issues/${t.issueId}`);
    expect(detail).toMatchObject({ status: 200, body: { status: "todo", interruption: {
      state: "waiting_for_user", responsibility: "user", userAction: null,
      observedRunId: planned!.id, canRetry: true, stoppedContinuation: { userId },
    } } });
    await retryStoppedRun(w, t, detail.body.interruption.observedRunId);
    expect((await pageInterruption(t))?.stoppedContinuation).toBeUndefined();
  }, 60_000);

  it.each(["reassigned", "done", "cancelled", "retried"])("retires the Stop notice once the task is %s", async change => {
    const w = await world(), t = await w.task(), run = await atLimit(w, t, "tool calls");
    await run.turn("turn.completed");
    const [planned] = (await w.end(t, run)).retries;
    expect((await pressStop(planned!.id)).status).toBe(200);
    expect(await pageInterruption(t)).toMatchObject({ state: "waiting_for_user", responsibility: "user", userAction: null,
      observedRunId: planned!.id, canRetry: true, stoppedContinuation: { userId } });
    if (change === "retried") {
      await retryStoppedRun(w, t, planned!.id);
    } else {
      await w.personUpdates(t.issueId, change === "reassigned" ? { assigneeAgentId: w.peer.id } : { status: change });
    }
    expect((await pageInterruption(t))?.stoppedContinuation).toBeUndefined();
  }, 60_000);

  it("keeps an accepted card's own notice and Retry when the person stops its waiting continuation", async () => {
    const w = await world(), t = await w.task(), run = await atLimit(w, t, "writes to other tasks");
    await run.turn("turn.completed");
    const [planned] = (await w.end(t, run)).retries;
    const [card] = await w.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: t.issueId,
      sourceRunId: run.runId, createdByAgentId: w.worker.id, kind: "request_confirmation", status: "accepted",
      resolvedByUserId: userId, resolvedAt: new Date(), continuationPolicy: "wake_assignee",
      payload: { version: 1, prompt: "Publish the release notes?" }, result: { version: 1, outcome: "accepted" } }).returning();
    await w.db.update(heartbeatRuns).set({ contextSnapshot: { ...planned!.contextSnapshot, interactionId: card!.id,
      interactionStatus: "accepted" } }).where(eq(heartbeatRuns.id, planned!.id));
    expect((await pressStop(planned!.id)).status).toBe(200);
    expect(await pageInterruption(t)).toMatchObject({ state: "failed", canRetry: true, observedRunId: planned!.id,
      retryWait: { reason: "stopped_accepted_confirmation", message: "Your accepted confirmation was not applied because the run was stopped." } });
  }, 60_000);

  it("keeps an ordinary Stop without a limit resolved", async () => {
    const w = await world(), t = await w.task();
    const [queued] = await w.db.insert(heartbeatRuns).values({ companyId: w.companyId, agentId: w.worker.id, issueId: t.issueId,
      status: "queued", invocationSource: "on_demand", contextSnapshot: { issueId: t.issueId } }).returning();
    expect((await pressStop(queued!.id)).status).toBe(200);
    expect(await pageInterruption(t)).toMatchObject({ state: "resolved", observedRunId: queued!.id, canRetry: false });
  }, 60_000);

  it.each(eachServer)("a second Stop, and a Stop on the waiting continuation, are answered at the limit on %s (%s)", async (limit, count) => {
    processes(count);
    const w = await world(), t = await w.task(), run = await atLimit(w, t, limit);
    await run.turn("turn.completed");
    expect((await Promise.all([pressStop(run.runId), pressStop(run.runId)])).map(press => press.status)).toEqual([200, 200]);
    const [planned] = (await w.end(t, run)).retries;
    expect(planned).toMatchObject({ status: "scheduled_retry" });
    expect(await pressStop(planned!.id)).toMatchObject({ status: 200, body: { status: "cancelled" } });
    expect(await pressStop(planned!.id)).toMatchObject({ status: 200, body: { status: "cancelled" } });
    await expectNoContinuation(w, t, run);
  }, 120_000);

  it.each(["empty pending", "missed hold", "missed turn"])("continues a quiet cap when the source mark is only a returned-input receipt, and not after a press: %s", async kind => {
    const w = await world(), t = await w.task();
    const { run, retries } = await w.cappedRun(t);
    const requestedAt = new Date().toISOString(), mark = { requestedAt, userId, returned: [randomUUID()] };
    const receipt = kind === "empty pending" ? { personStop: { ...mark, pending: [] } }
      : kind === "missed hold" ? { personStop: mark, personStopHeld: { pressedAt: requestedAt, userId },
        personStopPresses: [{ pressId: randomUUID(), userId, pressedAt: requestedAt, target: "no_op", attemptId: null }] }
      : { personStop: { ...mark, interrupt: { attemptId: randomUUID(), turnId: `turn-${run.runId}`, state: "no_turn" } } };
    await w.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(receipt)}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.id, run.runId)));
    const cap = retries[0]!;
    // Nobody pressed in the first case. In the other two a person did, and the press found its turn over.
    if (kind !== "empty pending") {
      expect(await w.promote(cap)).toMatchObject({ outcome: "gate_suppressed", errorCode: STOOD_DOWN });
      await expectStopped(w, t);
      return;
    }
    expect(await w.promote(cap)).toMatchObject({ outcome: "promoted" });
    expect(await createPostgresRunDispatchAdapter(w.db).cancelStaleQueuedRun({ companyId: w.companyId,
      runId: cap.id, expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "not_stale" });
    const next = await w.start(t, cap.id);
    expect((await w.comment(next, w.targets[0]!.id)).status).toBe(201);
  }, 120_000);

  it.each(["promotion", "queued"])("a pending source Stop holds the continuation at %s and stays stopped after confirmation", async stage => {
    const w = await world(), t = await w.task();
    const { run, retries } = await w.cappedRun(t);
    const cap = retries[0]!, { db, companyId } = w;
    if (stage === "queued") expect(await w.promote(cap)).toMatchObject({ outcome: "promoted" });
    const source = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.runId));
    const press = { personStop: { requestedAt: new Date().toISOString(), userId, pending: [randomUUID()] } };
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(press)}::jsonb` }).where(source);
    if (stage === "promotion") expect(await w.promote(cap)).toMatchObject({ outcome: "gate_suppressed", errorCode: STOOD_DOWN });
    else expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: cap.id,
      expectedStatus: "queued", now: new Date() })).toMatchObject({ outcome: "cancelled", errorCode: STOOD_DOWN });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} #- '{personStop,pending}'` }).where(source);
    expect(await w.promote(cap)).toMatchObject({ outcome: "not_promoted" });
    await expectStopped(w, t);
    expect((await w.outcome(t, run.runId)).retries).toMatchObject([{ status: "cancelled", startedAt: null }]);
  }, 120_000);

  it("a stopped continuation that an older run's hold also keeps back ends, and records what it waited for", async () => {
    const w = await world(), t = await w.task(), { db, companyId } = w;
    const { run, retries } = await w.cappedRun(t), cap = retries[0]!, older = randomUUID();
    expect(await w.promote(cap)).toMatchObject({ outcome: "promoted" });
    await db.insert(heartbeatRuns).values({ id: older, companyId, agentId: w.worker.id, invocationSource: "assignment", status: "failed",
      runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: t.issueId, nativeSessionId: t.sessionId, runnerInstanceId: randomUUID(),
      completionContractId: t.contractId, completionContractSha256: t.contractSha256, errorCode: "native_session_interrupted",
      startedAt: new Date(Date.now() - 7_200_000), finishedAt: new Date(Date.now() - 3_600_000), contextSnapshot: { issueId: t.issueId } });
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-terminal:${older}`, status: "active", ownerType: "system",
      returnOwnerAgentId: w.worker.id, nextAction: "Continue the interrupted task.", evidence: { runId: older } }).returning();
    expect((await pressStop(run.runId)).status).toBe(200);
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: cap.id, expectedStatus: "queued",
      now: new Date() })).toMatchObject({ outcome: "cancelled" });
    expect(await readRun(w, cap.id)).toMatchObject({ status: "cancelled", startedAt: null, resultJson: { cancelledByActorType: "user",
      cancelledByUserId: userId, executionWait: { recoveryActionId: hold!.id } } });
    expect((await w.outcome(t, run.runId)).retries.filter(retry => retry.status !== "cancelled")).toEqual([]);
  }, 120_000);

  it.each(["source", "older run", "system"])("after queueing the cap continuation, check the Stop on: %s", async scenario => {
    const w = await world(), t = await w.task();
    const { db, companyId } = w;
    const older = scenario === "older run" ? await w.cappedRun(t) : null;
    const parent = older?.retries[0];
    if (parent) expect(await w.promote(parent)).toMatchObject({ outcome: "promoted" });
    const source = await w.start(t, parent?.id);
    await w.writeUntilRefused(source);
    const [cap] = (await w.end(t, source)).retries;
    expect(await w.promote(cap!)).toMatchObject({ outcome: "promoted" });
    // A persisted receipt becomes visible to the queued check after promotion.
    // The HTTP case above exercises the actual admission of a late Stop.
    const receipt = scenario === "system" ? { startupCancellation: { requestedAt: new Date().toISOString() },
      cancellation: requestedRunCancellation({}, "System cleanup") } : { personStop: { requestedAt: new Date().toISOString(), userId } };
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(receipt)}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, older?.run.runId ?? source.runId)));
    const check = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: cap!.id, expectedStatus: "queued", now: new Date() });
    expect.soft(check.outcome).toBe(scenario === "source" ? "cancelled" : "not_stale");
    const after = await w.outcome(t, source.runId);
    expect.soft(after.retries).toMatchObject([{ status: scenario === "source" ? "cancelled" : "queued", startedAt: null }]);
    expect(after.issue).toMatchObject({ status: "in_progress", unblockDescriptor: null });
    if (scenario === "source") {
      await expectStopped(w, t);
      await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
        args: ["-e", "console.log('received')"], cwd: process.cwd() } }).where(eq(agents.id, w.worker.id));
      const retry = await fetch(`${server.apiUrl}/api/issues/${t.issueId}/retry`, { method: "POST",
        headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" },
        body: JSON.stringify({ observedRunId: cap!.id, idempotencyKey: randomUUID() }) });
      expect(retry.status).toBe(202);
      expect(await retry.json()).toMatchObject({ accepted: true, stale: false });
      await expect.poll(async () => db.select({ status: heartbeatRuns.status, count: heartbeatRuns.scheduledRetryAttempt,
        reason: heartbeatRuns.scheduledRetryReason }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.issueId, t.issueId), sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'task_retry'`)),
      { timeout: 30_000 }).toEqual([{ status: "succeeded", count: 0, reason: null }]);
    }
  }, 120_000);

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
