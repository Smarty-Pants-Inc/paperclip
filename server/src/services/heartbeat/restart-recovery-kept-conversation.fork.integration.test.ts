// Fork: recovery chooses a conversation independently of the execution workspace.
// PostgreSQL, queue, Runner, session publication and PRP are real; only the model is local.
import { randomUUID } from "node:crypto";
import { hashPassword } from "better-auth/crypto";
import request from "supertest";
import { createApp } from "../../app.js";
import { createBetterAuthInstance, createBetterAuthHandler, resolveBetterAuthSession } from "../../auth/better-auth.js";
import type { Config } from "../../config.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { currentControllerProcessStamp } from "../controller-process-identity.js";
import { createDecisionWakeOriginAgent } from "../decision-wakeup.js";
import { boardAuthService } from "../board-auth.js";
import { findAutomaticSteeringHead } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "./retries.js";
import { SERVER_RESTART_RETRY_MAX_ATTEMPTS } from "../execution-recovery-attempt.js";
import { waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { cp, mkdir, readFile, writeFile } from "node:fs/promises";
import { scopedRunnerdStateRoot } from "../native-runtime/native-session-executor.js";
import { requeueNativePreDispatchInput } from "../native-runtime/native-predispatch-input.js";
import { materializeNativeResumeRefusedContinuation } from "../native-runtime/native-provider-capacity-retry.js";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import {
  activityLog, agentTaskSessions, agentWakeupRequests, agents, authAccounts, authUsers, companies,
  companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations, principalPermissionGrants, runIdentityContexts,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { aiConnectionService } from "../ai-connections.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";

import { issueService } from "../issues.js";
import { executionWorkspaceService } from "../execution-workspaces.js";
import { instanceSettingsService } from "../instance-settings.js";
import { requestTaskRetry } from "../task-retry.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const fixture = nativeRestartFixture();
  let db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, owner: string, commenter: string, grantId: string, calls: string;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let api: Awaited<ReturnType<typeof createApp>> | undefined;
  let afterClaim: ((id: string) => Promise<void>) | undefined;
  let inspectSteeringFor: string | undefined;
  let steerable: { automatic?: string; manual?: string } | undefined;
  let missingState: boolean;
  let pi: boolean;
  const priorStates = new Map<string, { root: string; pid: number; processGroupId: number | null; startedAt: string }>();
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];

  beforeEach(async () => {
    const { temporary, runtimeRoot } = fixture.current;
    db = createDb(temporary.connectionString);
    resetBacklogContinuationPacingForTests(db);
    // The sweep also visits previous companies. Keep their queued work out of this case.
    if (companyId) await db.update(agents).set({ status: "paused" }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    companyId = randomUUID(); agentId = randomUUID(); owner = randomUUID(); commenter = randomUUID();
    const root = join(runtimeRoot, agentId), proxy = join(root, "local-provider"), reply = join(root, "result.json");
    calls = join(root, "opens");
    afterClaim = undefined;
    inspectSteeringFor = undefined;
    steerable = undefined;
    missingState = false;
    pi = false;
    await mkdir(root);
    await db.insert(authUsers).values([
      { id: owner, name: "Owner", email: `${randomUUID()}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() },
      { id: commenter, name: "Commenter", email: `${randomUUID()}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() },
    ]);
    await db.insert(companies).values({ id: companyId, name: "Restart recovery", issuePrefix: `RR${agentId.slice(0, 8).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values([
      { companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: commenter, principalType: "user", status: "active", membershipRole: "member" },
    ]);
    const grant = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, `shared-${agentId}`);
    grantId = grant.grantId;
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" }, permissions: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 }, aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...grant } } });
    // Keep the test peer's generated IDs clear of the registered mask for the managed provider home.
    await writeFile(proxy, `#!${process.execPath}
const pi = __filename.includes('pi-peer');
const thread = pi ? __filename.split('pi-peer-').at(-1) : process.argv[2];
const child = require('node:child_process').spawn(${JSON.stringify(fakeCodexAppServer)},
  ['--state-file', ${JSON.stringify(root)}+'/'+thread+'.json', '--terminal-result-file', ${JSON.stringify(reply)}, '--durable-turn-ids'],
  {stdio:['pipe','pipe','inherit']});
const {createInterface} = require('node:readline');
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.replaceAll('codex-thread-1', thread).replaceAll('provider-', 'prv1-'));
  const request = requests.get(frame.id);
  if (pi && request && frame.result) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {method, id, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start' || method === 'thread/resume') require('node:fs').appendFileSync(${JSON.stringify(calls)}, method+':'+(JSON.parse(line).params.threadId ?? thread)+'\\n');
  if (method === 'turn/start' && require('node:fs').existsSync(${JSON.stringify(calls)}+'.refuse')) {
    const message = 'pi_history_checkpoint_missing: session has no sealed checkpoint';
    const providerFailure = { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'turn', category: 'unknown',
      retryability: 'unknown', message, providerCode: 'pi_history_checkpoint_missing' };
    process.stdout.write(JSON.stringify({ id, error: { code: -32000, message, data: {providerFailure} } })+'\\n');
    return;
  }
  child.stdin.write(line.replaceAll(thread, 'codex-thread-1').replaceAll('prv1-', 'provider-')+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));\n`, { mode: 0o700 });
    heartbeat = heartbeatService(db, { beforeRunAttempt: async id => afterClaim?.(id), nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const opened = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        if (runId === inspectSteeringFor) {
          const [issue] = await db.select().from(issues).where(taskWhere(execution.binding.issueId));
          steerable = { automatic: (await findAutomaticSteeringHead(db, issue!, run!, false))?.commentId,
            manual: (await findAutomaticSteeringHead(db, issue!, run!, false, "manual"))?.commentId };
        }
        const { revision, criteria } = execution.completionContract.contract;
        await writeFile(reply, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Checked.",
          completionClaim: { contractRevision: revision, objectiveSatisfied: true,
            criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
        const piProxyPath = join(root, `pi-peer-thread-${execution.session.normalizedSessionId}`);
        if (pi) await cp(proxy, piProxyPath);
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const normalizedSessionId = execution.session.normalizedSessionId!;
          const bundle = createRunnerdCodexTransport({ runnerBinary: defaultCapabilityRunnerdBinary(),
            ...(pi ? { provider: "pi_rpc" as const, piProxyPath, piRpcModel: "example/model", codexCommand: fakeCodexAppServer, codexArgs: [] }
              : { codexCommand: proxy, codexArgs: [`thread-${normalizedSessionId}`] }),
            onSpawn: async meta => { priorStates.set(runId, { ...meta, root: scopedRunnerdStateRoot(execution) }); },
            stateDirectory: join(root, missingState ? 'empty-runner' : normalizedSessionId), lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return { descriptor: async () => (await opened).descriptor(), recoverSession: async (saved, options) => (await opened).recoverSession!(saved, options),
        openSession: async input => (await opened).openSession(input) };
    } });
  }, 60_000);

  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    for (const bundle of transports.splice(0)) await bundle.transport.close();
    if (api) {
      await api.locals.paperclipShutdown();
      api = undefined;
    }
    vi.unstubAllEnvs();
    priorStates.clear();
  });

  async function drain() {
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    for (const bundle of transports.splice(0)) await bundle.transport.close();
  }
  const opens = async () => (await readFile(calls, "utf8")).trim().split("\n");
  const runs = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt));
  const pointer = async (issueId: string) => (await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
    eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId))))[0]!;
  const wakeWhere = (id: string) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
  const holdWhere = (id: string) => and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, id));
  const taskWhere = (issueId: string) => and(eq(issues.companyId, companyId), eq(issues.id, issueId));
  async function reopen(issueId: string) {
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
  }
  async function manual(issueId: string, resumeFromRunId?: string) {
    const queued = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true,
      reason: resumeFromRunId ? "resume_process_lost_run" : "manual",
      requestedByActorType: "user", requestedByActorId: owner,
      payload: { issueId, taskId: issueId, ...(resumeFromRunId ? { resumeFromRunId } : {}) } });
    await drain();
    const run = (await runs(issueId)).at(-1)!;
    expect(run.id).toBe(queued?.id);
    return run;
  }
  async function start(workspace: "project_primary" | "default" = "project_primary") {
    const issueId = randomUUID();
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    // Keep the adapter's strategy fixed so that only the workspace category changes across Retry.
    await db.update(agents).set({ ...(pi ? { runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } } : {}),
      adapterConfig: { ...(pi ? { provider: "pi_rpc", model: "example/model" } : { provider: "codex", model: "test-model" }), lifecycleMode: "per_turn",
      ...(workspace === "project_primary" ? { workspaceStrategy: { type: workspace } } : {}) } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the draft", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: owner, createdByUserId: owner });
    const first = await manual(issueId);
    expect(first.status).toBe("succeeded");
    expect(first.nativeSessionId).toBeTruthy();
    await reopen(issueId);
    return { first, issueId };
  }

  /**
   * A task with a kept native conversation (saved session pointer + saved
   * checkpoint). A non-owner person commented last and the failed run's
   * responsible user is that commenter.
   */
  async function keptConversationTask(input: {
    /** The failed run failed after it started a provider turn, not only on a controller lease. */
    failedAfterTurn: boolean;
    errorCode?: string;
    error?: string;
    wake?: { actorType: "user" | "system"; actorId?: string; reason: string; commentId?: string };
    realPrior?: boolean;
    checkpointSessionId?: string;
    lastRunId?: "prior" | "failed";
    failedRunOwnSession?: boolean;
    workspaceFinalizationPending?: boolean;
    issueStatus?: string;
  }) {
    const issueId = randomUUID(), runId = randomUUID();
    const errorCode = input.errorCode ?? "native_session_interrupted";
    const error = input.error ?? "runner_remote_process_identity_unavailable";
    await db.insert(issues).values({ id: issueId, companyId, title: "Long conversation task", status: input.issueStatus ?? "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, statusVersion: 4 });
    const prior = input.realPrior ? await manual(issueId) : null;
    if (prior) {
      expect(prior.status).toBe("succeeded");
      await reopen(issueId);
    }
    const priorRunId = prior?.id ?? randomUUID(), sessionId = prior?.nativeSessionId ?? randomUUID();
    const now = Date.now();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: commenter,
      body: "The latest person input on this task." }).returning();
    const checkpoint = {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-1",
      providerSessionId: "provider-thread-1", activeTurnId: null,
      identity: { runId: input.failedRunOwnSession ? runId : priorRunId, companyId, agentId, issueId,
        sessionId: input.checkpointSessionId ?? sessionId },
      terminal: { turnTerminalState: "completed" },
    };
    if (!prior) await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
        sessionIdAfter: sessionId, nativeSessionId: sessionId, driverKind: "pi_rpc",
        runnerProfileJson: { sessionCheckpoint: checkpoint },
        createdAt: new Date(now - 400_000), startedAt: new Date(now - 399_000), finishedAt: new Date(now - 340_000) },
    ]);
    const wakeCommentId = input.wake?.commentId ?? (input.wake?.reason === "issue_commented" ? comment!.id : undefined);
    let wakeId: string | undefined;
    if (input.wake) {
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: input.wake.reason, status: "finished", requestedByActorType: input.wake.actorType,
        requestedByActorId: input.wake.actorId ?? null,
        payload: { issueId, ...(wakeCommentId ? { commentId: wakeCommentId } : {}) } }).returning();
      wakeId = wake!.id;
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      issueId, wakeupRequestId: wakeId, invocationSource: input.wake?.actorType === "system" ? "assignment" : "automation",
      triggerDetail: input.wake?.actorType === "system" ? "system" : "manual",
      responsibleUserId: input.wake?.actorType === "system" ? commenter : (input.wake?.actorId ?? commenter),
      contextSnapshot: { issueId, taskId: issueId,
        wakeReason: input.wake?.reason ?? "issue_assigned",
        ...(wakeCommentId ? { wakeCommentId, commentId: wakeCommentId } : {}) },
      sessionIdBefore: sessionId, errorCode, nativePhase: "terminal_failure", error,
      nextEventSeq: input.failedAfterTurn ? 3 : 2,
      driverKind: input.failedRunOwnSession ? "pi_rpc" : null,
      nativeSessionId: input.failedRunOwnSession ? sessionId : null,
      runnerProfileJson: { ...(!prior ? { sessionCheckpoint: checkpoint } : {}),
        ...(input.workspaceFinalizationPending ? { nativeWorkspaceFinalizationOwner: "cleanup-pending" } : {}) },
      createdAt: new Date(now), startedAt: new Date(now), finishedAt: new Date(now) });
    if (wakeId) await db.update(agentWakeupRequests).set({ runId }).where(wakeWhere(wakeId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: errorCode,
      recoveryState: "blocked" });
    if (!prior) await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, sessionDisplayId: sessionId,
      lastRunId: input.lastRunId === "failed" ? runId : priorRunId });
    if (input.failedAfterTurn) {
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId, agentId, eventType: "turn.started", stream: "provider", level: "info", message: "turn started",
          payload: { turnId: "turn-1" }, seq: 1 },
        { companyId, runId, agentId, eventType: "native.remote_runner_recovery_failed", stream: "system", level: "warn",
          message: "runner process is not running", seq: 2,
          payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: true } } },
      ]);
    } else {
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType: "native.remote_runner_recovery_failed",
        stream: "system", level: "warn", message: "runner process is not running", seq: 1,
        payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: false } } });
    }
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Waiting for execution recovery.",
      maxAttempts: 3, evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    return { issueId, priorRunId, runId, sessionId, actionId: action!.id, commentId: comment!.id };
  }

  async function occupySlot() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    return async () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, busy!.id)));
  }

  async function deliver() {
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }

  // (a) + (b) A system wake after a non-owner person's comment, failing before provider work and before any workspace
  // export. Today the automatic Retry is requested under the newest commenter's user id and starts a fresh session.
  realProcessIt("retries a system wake's pre-provider failure under the task owner, never the newest commenter, and resumes the kept conversation", async () => {
    const f = await keptConversationTask({ failedAfterTurn: false,
      wake: { actorType: "system", reason: "issue_assigned" } });
    await db.delete(issueRecoveryActions).where(holdWhere(f.actionId));
    const retry = await requestInterruptedNativeTurnRetry(db, f.runId);
    expect(retry).toMatchObject({ requested: true });
    const requestId = (retry as { requestId: string }).requestId;
    const [receipt] = await db.select().from(agentWakeupRequests).where(wakeWhere(requestId));
    expect.soft(receipt?.requestedByActorId, "the retry's acting user is the task owner, not the newest commenter").toBe(owner);
    const [activity] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.retry_requested")));
    expect.soft(activity?.details).toMatchObject({ initiatedBy: "restart_recovery", onBehalfOfUserId: owner });
    expect.soft(JSON.stringify(activity?.details)).not.toContain(commenter);
    await occupySlot();
    await heartbeat.resumeTaskRetry(companyId, requestId);
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`));
    await heartbeat.drainActiveRunExecutions();
    expect.soft(next, "the automatic retry run").toBeDefined();
    expect.soft(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(next!.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  // (c) + (b) A kept conversation whose run failed after a provider turn ran (not only on a controller lease) and
  // exported no workspace. The recovery continuation must name the session kept, keep the isolation (fresh workspace)
  // apart from the session, and deliver a retry run that resumes the conversation in a fresh isolated workspace.
  realProcessIt("keeps the conversation, not starts a fresh session, for a recovery continuation after a turn ran with no workspace export", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      workspaceFinalizationPending: true, issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded", isolation: "fresh_isolated_workspace" });
    const [hold] = await db.select().from(issueRecoveryActions).where(holdWhere(f.actionId));
    expect(hold!.evidence.freshContinuation).toMatchObject({ isolation: "fresh_isolated_workspace", session: "kept" });
    await occupySlot();
    await deliver();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${f.runId}`));
    await heartbeat.drainActiveRunExecutions();
    expect(next, "the continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next!.sessionIdBefore).toBe(f.sessionId);
    expect(next!.contextSnapshot?.freshContinuationIsolation).toBe(f.actionId);
    expect(next!.responsibleUserId).toBe(owner);
  }, 60_000);

  // A run that failed with native_continuation_requires_reconciliation and a kept conversation continues that same
  // conversation from its last saved point: recovery must not call it fresh while a saved checkpoint can be accepted.
  realProcessIt("continues the saved conversation when recovery resolves a native_continuation_requires_reconciliation failure", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, errorCode: "native_continuation_requires_reconciliation",
      error: "native session requires reconciliation", failedRunOwnSession: true, lastRunId: "failed",
      workspaceFinalizationPending: true, issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded", isolation: "fresh_isolated_workspace" });
    const [hold] = await db.select().from(issueRecoveryActions).where(holdWhere(f.actionId));
    expect(hold!.resolutionNote).toBe("continued_kept_from_last_saved");
    await occupySlot();
    await deliver();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${f.runId}`));
    await heartbeat.drainActiveRunExecutions();
    expect(next, "the continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next!.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  // A parked message is the person's own instruction, even with an intact checkpoint.
  realProcessIt("keeps the saved wake's own author and fresh-session policy after an interrupted turn", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed" });
    const context = await saveAndRecoverComment(f);
    expect(context.forceFreshSession).toBe(true);
    expect(context.previousRunId).toBe(f.runId);
    expect(context.savedInputFreshContinuation).toMatchObject({ sourceRunId: f.runId });
    await occupySlot();
    await deliver();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`,
      sql`${heartbeatRuns.id} <> ${f.priorRunId}`));
    expect(next, "the saved-input continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next!.responsibleUserId).toBe(commenter);
  }, 60_000);

  // A checkpoint that cannot be accepted (it names another session) must not silently be called kept: the task records
  // a named reason for starting fresh.
  realProcessIt("names why the kept conversation cannot continue when the saved checkpoint cannot be accepted", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      checkpointSessionId: randomUUID(), issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const [hold] = await db.select().from(issueRecoveryActions).where(holdWhere(f.actionId));
    const fresh = hold!.evidence.freshContinuation as Record<string, unknown>;
    expect(fresh.session).not.toBe("kept");
    expect(fresh.sessionKeepRefusal).toMatchObject({ code: "native_session_checkpoint_mismatch" });
    expect(String(hold!.nextAction)).toContain("native_session_checkpoint_mismatch");
  }, 60_000);

  async function parkComment(f: Awaited<ReturnType<typeof keptConversationTask>>, ids = [f.commentId], actor = commenter) {
    const [savedWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: actor,
      payload: { issueId: f.issueId, commentId: f.commentId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeCommentId: f.commentId, commentId: f.commentId, wakeCommentIds: ids, wakeReason: "issue_commented",
        source: "issue.comment" } } }).returning();
    return savedWake!;
  }

  async function saveAndRecoverComment(f: Awaited<ReturnType<typeof keptConversationTask>>) {
    const savedWake = await parkComment(f);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    const [wake] = await db.select().from(agentWakeupRequests).where(wakeWhere(savedWake!.id));
    return (wake!.payload as { _paperclipWakeContext?: Record<string, unknown> })._paperclipWakeContext ?? {};
  }

  realProcessIt("a restart without parked input resumes the prior writer's unrevoked checkpoint", async () => {
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliver();
    await drain();
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    expect(all.at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: f.sessionId, responsibleUserId: owner });
    expect(await opens()).toEqual([`thread/start:thread-${f.sessionId}`, `thread/resume:thread-${f.sessionId}`]);
  }, 60_000);

  realProcessIt("acts for the task owner after a forced start-over and resumes that conversation on the next ordinary run", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      checkpointSessionId: randomUUID(), issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliver();
    await drain();
    const [startOver] = (await runs(f.issueId)).filter(run => run.id !== f.runId && run.id !== f.priorRunId);
    expect(startOver).toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
    expect.soft(startOver!.responsibleUserId).toBe(owner);
    const saved = await pointer(f.issueId);
    expect(saved.lastRunId).toBe(startOver!.id);
    expect(saved.sessionParamsJson?.sessionId).toBe(startOver!.nativeSessionId);
    expect.soft(String(saved.sessionParamsJson?.paperclipAiCredentialIdentity).split(":").slice(0, 2)).toEqual([grantId, owner]);
    await reopen(f.issueId);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
        wakeReason: "issue_monitor_due", source: "issue.monitor" } });
    await drain();
    const ordinary = (await runs(f.issueId)).at(-1)!;
    expect(ordinary.id).not.toBe(startOver!.id);
    expect(ordinary).toMatchObject({ status: "succeeded", responsibleUserId: owner, nativeSessionId: startOver!.nativeSessionId });
    expect(ordinary.resultJson?.configFreshness).toMatchObject({ session: { reset: false, taskSessionReused: true } });
    expect((await pointer(f.issueId)).lastRunId).toBe(ordinary.id);
    expect(await opens()).toEqual([`thread/start:thread-${startOver!.nativeSessionId}`, `thread/resume:thread-${startOver!.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("an explicit pending workspace choice still resets the conversation at admission", async () => {
    const { first, issueId } = await start();
    const [task] = await db.select().from(issues).where(taskWhere(issueId));
    const requested = await executionWorkspaceService(db).selectTaskWorkspace({ companyId, issueId,
      actor: { type: "board", source: "local_implicit", isInstanceAdmin: true }, selection: { kind: "task_directory" },
      expectedBindingRevision: task!.workspaceBindingRevision, requestKey: randomUUID() });
    expect(requested.kind).toBe("scheduled");
    const next = await manual(issueId);
    expect(next.status).toBe("succeeded");
    expect(next.resultJson?.configFreshness).toMatchObject({ session: { reset: true,
      resetReasons: expect.arrayContaining(["the task workspace selection changed"]) } });
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await opens()).toEqual([`thread/start:thread-${first.nativeSessionId}`, `thread/start:thread-${next.nativeSessionId}`]);
  }, 60_000);

  async function openBoard() {
    vi.stubEnv("BETTER_AUTH_SECRET", randomUUID());
    const root = join(fixture.current.runtimeRoot, agentId);
    const origin = "http://127.0.0.1:3100";
    const auth = createBetterAuthInstance(db, { deploymentMode: "authenticated", deploymentExposure: "private",
      authBaseUrlMode: "explicit", authPublicBaseUrl: origin, authDisableSignUp: true } as Config, [origin]);
    api = await createApp(db, { uiMode: "none", serverPort: 3100, storageService: createStorageService(createLocalDiskStorageProvider(join(root, "storage"))),
      deploymentMode: "authenticated", deploymentExposure: "private", allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1",
      authReady: true, authPublicBaseUrl: origin, companyDeletionEnabled: false, instanceId: randomUUID(),
      localPluginDir: join(root, "plugins"), managedPluginAutoInstall: [], decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) },
      betterAuthHandler: createBetterAuthHandler(auth), resolveSession: req => resolveBetterAuthSession(auth, req) });
    const signIn = async (userId: string) => {
      const [user] = await db.select().from(authUsers).where(eq(authUsers.id, userId));
      const password = randomUUID();
      await db.insert(authAccounts).values({ id: randomUUID(), issuer: "local:credential", accountId: userId, providerId: "credential",
        userId, password: await hashPassword(password), createdAt: new Date(), updatedAt: new Date() });
      const browser = request.agent(api!).set("Origin", origin);
      await browser.post("/api/auth/sign-in/email").send({ email: user!.email, password }).expect(200);
      return browser;
    };
    const boardKey = async (userId: string) => {
      const { token } = await boardAuthService(db).createNamedBoardApiKey({ userId, companyId, name: "Conversation" });
      return request.agent(api!).set("Origin", origin).set("Authorization", `Bearer ${token}`);
    };
    return Object.assign(async (userId: string, path: string, body: Record<string, unknown>) => {
      const response = await (await signIn(userId)).post(`/api/${path}`).send(body);
      expect(response.status).toBeLessThan(300);
      expect(response.body.id).toBeTruthy();
      return response.body.id as string;
    }, { signIn, boardKey });
  }

  const taskWakes = (issueId: string) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).orderBy(asc(agentWakeupRequests.requestedAt));

  realProcessIt("an automatic system Retry with parked input keeps the source actor and fresh policy", async () => {
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true,
      wake: { actorType: "system", reason: "issue_assigned" } });
    await db.delete(issueRecoveryActions).where(holdWhere(f.actionId));
    await parkComment(f);
    const retry = await requestInterruptedNativeTurnRetry(db, f.runId);
    expect(retry).toMatchObject({ requested: true });
    const requestId = (retry as { requestId: string }).requestId;
    const [requestRow] = await db.select().from(agentWakeupRequests).where(wakeWhere(requestId));
    expect.soft(requestRow?.requestedByActorId).toBe(commenter);
    const release = await occupySlot();
    await heartbeat.resumeTaskRetry(companyId, requestId);
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect.soft(next.contextSnapshot?.forceFreshSession).toBe(true);
    expect(next.status).toBe("succeeded");
    expect(next.responsibleUserId).toBe(commenter);
    expect(next.contextSnapshot?.wakeCommentIds).toContain(f.commentId);
    expect(next.nativeSessionId).not.toBe(f.sessionId);
  }, 60_000);

  realProcessIt.each(["edit", "Pi setup"] as const)("a parked message in an isolated recovery keeps the interrupted actor: %s", async mode => {
    pi = mode === "Pi setup";
    const board = pi ? null : await openBoard();
    if (pi) await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const f = await keptConversationTask({ failedAfterTurn: true, realPrior: true, workspaceFinalizationPending: true });
    await parkComment(f);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" })).toMatchObject({
      kind: "continued", delivery: "recorded", isolation: "fresh_isolated_workspace" });
    const release = await occupySlot();
    await deliver();
    await drain();
    const queued = (await runs(f.issueId)).at(-1)!;
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: f.runId, contextSnapshot: { wakeCommentIds: [f.commentId] } });
    const edited = "Recalculate only the second column.";
    if (pi) {
      await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn",
        piRpcThinkingLevel: "invalid" } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    } else {
      const browser = await board!.boardKey(commenter);
      const path = `/api/issues/${f.issueId}/queued-comments`;
      const { body: queue } = await browser.get(path).expect(200);
      expect(queue.entries).toMatchObject([{ comment: { id: f.commentId }, canEdit: true }]);
      await browser.patch(`${path}/${f.commentId}`).send({ queueId: queue.queueId, revision: queue.revision, body: edited }).expect(200);
    }
    await release();
    await drain();
    const recovered = (await runs(f.issueId)).find(r => r.id === queued.id)!;
    expect.soft(recovered.responsibleUserId).toBe(commenter);
    expect.soft(recovered.contextSnapshot?.forceFreshSession).toBe(true);
    if (pi) {
      expect(recovered).toMatchObject({ status: "failed", resultJson: { executionRecovery: { providerWorkStarted: false } } });
      expect(recovered.error).toContain("pi_thinking_level_invalid");
      await requeueNativePreDispatchInput(db, { companyId, id: recovered.id });
      expect((await taskWakes(f.issueId)).filter(w => w.payload?.preDispatchSourceRunId === recovered.id)).toMatchObject([
        { requestedByActorId: commenter, status: "deferred_issue_execution", runId: null,
          payload: { preDispatchInputOnly: true, commentId: f.commentId } },
      ]);
    } else {
      expect(recovered.status, recovered.error ?? "isolated recovery").toBe("succeeded");
      const account = recovered.contextSnapshot?.aiConnection as { sessionIdentity?: string } | undefined;
      expect.soft(account?.sessionIdentity?.split(":").slice(0, 2)).toEqual([grantId, commenter]);
      const submitted = await db.select({ carried: sql<boolean>`position(${edited} in ${heartbeatRunEvents.payload}::text) > 0` })
        .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
          eq(heartbeatRunEvents.runId, queued.id)));
      expect(submitted).toEqual([{ carried: true }]);
    }
  }, 60_000);

  realProcessIt.each(["two authors", "a different requester"])("a saved batch with %s is not an owner restart", async shape => {
    const f = await keptConversationTask({ failedAfterTurn: true, realPrior: true });
    const [other] = shape === "two authors" ? await db.insert(issueComments).values({ companyId, issueId: f.issueId,
      authorType: "user", authorUserId: owner, body: "One more source for the report." }).returning() : [];
    if (other) await parkComment(f, [other.id, f.commentId]);
    else await parkComment(f, [f.commentId], owner);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    await deliver();
    await drain();
    const run = (await runs(f.issueId)).at(-1)!;
    expect.soft(run.status).toBe("succeeded");
    expect.soft(run.responsibleUserId).toBe(commenter);
    expect.soft(run.contextSnapshot?.forceFreshSession).toBe(true);
    const accepted = await db.select({ id: runIdentityContexts.messageId, user: runIdentityContexts.responsibleUserId,
      cause: runIdentityContexts.cause }).from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId),
        eq(runIdentityContexts.runId, run.id), eq(runIdentityContexts.status, "accepted"), sql`${runIdentityContexts.messageId} is not null`));
    expect(accepted).toHaveLength(other ? 2 : 1);
    expect(accepted).toContainEqual({ id: f.commentId, user: commenter, cause: "instruction" });
    if (other) expect(accepted).toContainEqual({ id: other.id, user: owner, cause: "instruction" });
  }, 60_000);

  realProcessIt.each([true, false])("a saved owner message stays on the ordinary fresh path (edited: %s)", async edit => {
    const board = edit ? await openBoard() : null;
    const f = await keptConversationTask({ failedAfterTurn: true, realPrior: true });
    await db.update(issueComments).set({ authorUserId: owner }).where(and(eq(issueComments.companyId, companyId), eq(issueComments.id, f.commentId)));
    await parkComment(f, [f.commentId], owner);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    const release = await occupySlot();
    await deliver();
    await drain();
    if (board) {
      const browser = await board.boardKey(owner);
      const path = `/api/issues/${f.issueId}/queued-comments`;
      const { body: queue } = await browser.get(path).expect(200);
      await browser.patch(`${path}/${f.commentId}`).send({ queueId: queue.queueId, revision: queue.revision, body: "A different request." }).expect(200);
    }
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status, next.error ?? "saved owner input").toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(f.sessionId);
    expect((await opens()).at(-1)).toBe(`thread/start:thread-${next.nativeSessionId}`);
  }, 60_000);

  realProcessIt("a valid queued Resume never gets a later Send as history, objective or turn input", async () => {
    const board = await openBoard();
    const { first, issueId } = await start("default");
    const release = await occupySlot();
    const browser = await board.boardKey(owner);
    const selected = await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "resume_process_lost_run", payload: { issueId, taskId: issueId, resumeFromRunId: first.id } }).expect(202);
    const text = "Please check the postponed appendix.";
    const sent = await browser.post(`/api/issues/${issueId}/comments`).send({ body: text }).expect(201);
    await waitForCondition("later receipt", async () => (await taskWakes(issueId)).some(w => w.payload?.commentId === sent.body.id));
    await release();
    await drain();
    const all = await runs(issueId);
    const resume = all.find(r => r.id === selected.body.id)!;
    expect(resume).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect.soft(JSON.stringify(resume.contextSnapshot?.executionContinuation ?? {}).includes(text), "later text in Resume history or objective").toBe(false);
    expect.soft(JSON.stringify(resume.runnerProfileJson?.nativeExecutionInput ?? {}).includes(text), "later text in Resume execution input").toBe(false);
    const submit = await db.select({ runId: heartbeatRunEvents.runId }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    const followup = all.find(r => r.contextSnapshot?.wakeCommentId === sent.body.id);
    expect(followup).toMatchObject({ status: "succeeded", responsibleUserId: owner });
    expect(submit).toEqual([{ runId: followup!.id }]);
  }, 60_000);

  realProcessIt.each([true, false])("a queued revision keeps the commenter's identity and account (edited: %s)", async edited => {
    const board = await openBoard();
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    await saveAndRecoverComment(f);
    const release = await occupySlot();
    await deliver();
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    const browser = await (edited ? board.signIn(commenter) : board.boardKey(commenter));
    const path = `/api/issues/${f.issueId}/queued-comments`;
    const { body: queue } = await browser.get(path).expect(200);
    expect(queue.entries).toMatchObject([{ comment: { id: f.commentId }, canEdit: true }]);
    const body = edited ? "The edited instruction replaces the earlier one." : queue.entries[0].comment.body;
    await browser.patch(`${path}/${f.commentId}`).send({ queueId: queue.queueId, revision: queue.revision, body }).expect(200);
    await release();
    await drain();
    const current = (await runs(f.issueId)).find(r => r.id === carrier.id)!;
    expect.soft(current).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { forceFreshSession: true } });
    const account = current.contextSnapshot?.aiConnection as { sessionIdentity?: string } | undefined;
    expect.soft(account?.sessionIdentity?.split(":").slice(0, 2)).toEqual([grantId, commenter]);
    const accepted = await db.select({ user: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause })
      .from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, carrier.id),
        eq(runIdentityContexts.messageId, f.commentId), eq(runIdentityContexts.status, "accepted")));
    expect.soft(accepted).toEqual([{ user: commenter, cause: "instruction" }]);
    const submitted = await db.select({ carried: sql<boolean>`position(${body as string} in ${heartbeatRunEvents.payload}::text) > 0` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        eq(heartbeatRunEvents.runId, carrier.id)));
    expect(submitted).toEqual([{ carried: true }]);
  }, 60_000);

  realProcessIt.each([true, false])("a saved opening and a later Send are submitted once under the commenter (edited: %s)", async edit => {
    const board = await openBoard();
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    await saveAndRecoverComment(f);
    const release = await occupySlot();
    await deliver();
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    const browser = await (edit ? board.signIn(commenter) : board.boardKey(commenter));
    const path = `/api/issues/${f.issueId}/queued-comments`;
    const { body: queue } = await browser.get(path).expect(200);
    const opening = edit ? "Include the revised budget." : "The latest person input on this task.";
    const later = "Append the December breakdown.";
    if (edit) await browser.patch(`${path}/${f.commentId}`).send({ queueId: queue.queueId, revision: queue.revision, body: opening }).expect(200);
    const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: later }).expect(201);
    await waitForCondition("Send admitted after edit", async () => (await taskWakes(f.issueId)).some(w => w.payload?.commentId === sent.body.id));
    await release();
    await drain();
    await drain();
    const submitted = await db.select({ runId: heartbeatRunEvents.runId,
      opening: sql<boolean>`position(${opening} in ${heartbeatRunEvents.payload}::text) > 0`,
      later: sql<boolean>`position(${later} in ${heartbeatRunEvents.payload}::text) > 0` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`${heartbeatRunEvents.runId} <> ${f.priorRunId}`));
    expect.soft(submitted).toEqual([{ runId: carrier.id, opening: true, later: true }]);
    const completed = (await runs(f.issueId)).filter(r => r.id !== f.runId && r.id !== f.priorRunId);
    expect(completed).toMatchObject([{ id: carrier.id, status: "succeeded", responsibleUserId: commenter,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } }]);
  }, 60_000);

  realProcessIt("a manual Pause before Pi dispatch keeps the saved opening for its commenter", async () => {
    pi = true;
    const board = await openBoard();
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    await saveAndRecoverComment(f);
    await occupySlot();
    await deliver();
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: owner, permissionKey: "agents:create" });
    const browser = await board.signIn(owner);
    const pause = await browser.post(`/api/agents/${agentId}/pause`).send({});
    expect([200, 202], pause.body.error).toContain(pause.status);
    // The HTTP response confirms admission. Let the committed Pause finish
    // settling its cancellations before reading the queue or closing the app.
    await waitForCondition("manual Pause settled", async () => {
      const [agent] = await db.select({ state: agents.lifecycleState }).from(agents)
        .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
      return agent?.state === "paused";
    });
    const cancelled = (await runs(f.issueId)).find(r => r.id === carrier.id)!;
    expect(cancelled.status).toBe("cancelled");
    expect.soft(cancelled.responsibleUserId).toBe(commenter);
    expect(await opens()).toHaveLength(1);
    const saved = (await taskWakes(f.issueId)).filter(w => w.status === "deferred_issue_execution" && w.payload?.commentId === f.commentId);
    expect(saved).toMatchObject([{ runId: null, requestedByActorType: "user", requestedByActorId: commenter,
      payload: { executionWait: { trigger: "pause_lifted" } } }]);
  }, 60_000);

  realProcessIt("a failed Pi setup hands the recovered instruction back to its author once", async () => {
    pi = true;
    const setPi = (level: string) => db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn", piRpcThinkingLevel: level } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    await setPi("medium");
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    await saveAndRecoverComment(f);
    await setPi("not-a-thinking-level");
    await deliver();
    await drain();
    const failed = (await runs(f.issueId)).at(-1)!;
    expect(failed).toMatchObject({ status: "failed", resultJson: { executionRecovery: { providerWorkStarted: false } } });
    expect(failed.error).toContain("pi_thinking_level_invalid");
    expect(await opens()).toHaveLength(1);
    const handbacks = async () => (await taskWakes(f.issueId)).filter(w => w.payload?.preDispatchSourceRunId === failed.id);
    expect.soft(await handbacks()).toMatchObject([{ status: "deferred_issue_execution", runId: null,
      requestedByActorType: "user", requestedByActorId: commenter, payload: { preDispatchInputOnly: true, commentId: f.commentId } }]);
    await requeueNativePreDispatchInput(db, { id: failed.id, companyId });
    expect(await handbacks()).toHaveLength(1);
    await setPi("medium");
    const [note] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: commenter,
      body: "Carry the waiting message now." }).returning();
    await reopen(f.issueId);
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", requestedByActorType: "user",
      requestedByActorId: commenter, reason: "issue_commented", payload: { issueId: f.issueId, commentId: note!.id },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", source: "issue.comment",
        commentId: note!.id, wakeCommentId: note!.id, wakeCommentIds: [note!.id] } });
    await drain();
    const followup = (await runs(f.issueId)).at(-1)!;
    expect.soft(followup, `${followup.errorCode}: ${followup.error}`).toMatchObject({ status: "succeeded", responsibleUserId: commenter });
    const delivered = await db.select({ runId: heartbeatRunEvents.runId,
      original: sql<boolean>`position('The latest person input' in ${heartbeatRunEvents.payload}::text) > 0`,
      later: sql<boolean>`position('Carry the waiting message' in ${heartbeatRunEvents.payload}::text) > 0` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`${heartbeatRunEvents.runId} <> ${f.priorRunId}`));
    expect(delivered).toEqual([{ runId: followup.id, original: true, later: true }]);
  }, 60_000);

  realProcessIt.each(["send first", "resume first"] as const)("a refused Resume cannot consume a deferred Send: %s", async order => {
    const board = await openBoard();
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const release = await occupySlot();
    await deliver();
    await drain();
    const browser = await board.boardKey(commenter);
    const deferred = async () => (await taskWakes(f.issueId)).filter(w => w.status === "deferred_issue_execution");
    const resume = () => browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "resume_process_lost_run", payload: { issueId: f.issueId, taskId: f.issueId, resumeFromRunId: f.runId } }).expect(202);
    if (order === "resume first") await resume();
    const note = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: "A note independent of Resume." }).expect(201);
    await waitForCondition("receipt for the independent message", async () => (await taskWakes(f.issueId)).some(w => w.payload?.commentId === note.body.id));
    if (order === "send first") await resume();
    const waiting = await deferred();
    expect.soft(waiting.map(w => [w.payload?.resumeFromRunId ?? null, w.payload?.commentId ?? null])).toEqual(
      expect.arrayContaining([[f.runId, null], [null, note.body.id]]));
    if (order === "resume first") {
      const carrier = (await runs(f.issueId)).at(-1)!;
      await heartbeat.cancelRun(carrier.id, "Release the queued carrier", { suppressImmediateRecovery: true });
    }
    await release();
    await drain();
    await drain();
    const all = await runs(f.issueId);
    const resumed = all.filter(r => r.contextSnapshot?.resumeFromRunId === f.runId);
    if (order === "resume first") {
      expect.soft(resumed).toMatchObject([{ status: "failed", errorCode: "native_checkpoint_resume_refused" }]);
      expect.soft(resumed[0]?.contextSnapshot?.wakeCommentIds).toBeUndefined();
    } else {
      // The Send completed the task. Only its separate, now stale Resume is cancelled.
      const selection = (await taskWakes(f.issueId)).find(w => w.payload?.resumeFromRunId === f.runId);
      expect.soft(selection).toMatchObject({ status: "cancelled", runId: null });
    }
    const sends = all.filter(r => (r.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(note.body.id));
    expect(sends.map(r => [r.status, r.responsibleUserId, r.contextSnapshot?.resumeFromRunId ?? null])).toEqual([["succeeded", commenter, null]]);
  }, 60_000);

  realProcessIt("a Send before promotion folds in the same author's saved input once", async () => {
    const postAs = await openBoard();
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    await saveAndRecoverComment(f);
    const release = await occupySlot();
    const browser = await postAs.boardKey(commenter);
    const reply = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: "Follow up before recovery promotion." }).expect(201);
    const later = reply.body.id;
    await waitForCondition("new comment admission", async () => (await taskWakes(f.issueId)).some(w => w.payload?.commentId === later));
    await deliver();
    await drain();
    await release();
    await drain();
    await drain();
    const consumers = (await runs(f.issueId)).filter(r => r.id !== f.priorRunId && r.id !== f.runId);
    const submissions = await db.select({ runId: heartbeatRunEvents.runId,
      later: sql<boolean>`position('Follow up before recovery promotion' in ${heartbeatRunEvents.payload}::text) > 0` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`${heartbeatRunEvents.runId} <> ${f.priorRunId}`)).orderBy(asc(heartbeatRunEvents.id));
    expect.soft(submissions).toEqual([{ runId: consumers[0]?.id, later: true }]);
    expect.soft(consumers.map(r => [r.status, r.responsibleUserId, r.contextSnapshot?.wakeCommentIds])).toEqual([
      ["succeeded", commenter, [f.commentId, later]],
    ]);
    for (const run of consumers) {
      const claimed = run.contextSnapshot?.firstTurnQueuedInput as { commentIds?: string[] } | undefined;
      expect(claimed?.commentIds ?? []).not.toContain(f.commentId);
    }
  }, 60_000);

  realProcessIt("seals a same-author Send once when a claimed restart owes its original comment", async () => {
    const board = await openBoard();
    const browser = await board.boardKey(commenter);
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true,
      wake: { actorType: "user", actorId: commenter, reason: "issue_commented" } });
    expect((await taskWakes(f.issueId)).filter(w => w.status === "deferred_issue_execution")).toEqual([]);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const release = await occupySlot();
    await deliver();
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.commentId] } });
    const text = "Also calculate the revised subtotal.";
    let later: string | undefined;
    afterClaim = async id => {
      if (id !== carrier.id) return;
      const [running] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
      expect(running?.status).toBe("running");
      const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201);
      later = sent.body.id;
      await waitForCondition("Send behind claimed restart", async () => (await taskWakes(f.issueId))
        .some(w => w.status === "deferred_issue_execution" && w.payload?.commentId === later));
    };
    await release();
    await drain();
    await drain();
    expect(later).toBeTruthy();
    const submissions = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect.soft(submissions).toEqual([{ id: carrier.id }]);
    const completed = (await runs(f.issueId)).filter(r => r.id !== f.runId && r.id !== f.priorRunId);
    expect(completed.map(r => [r.id, r.status, r.responsibleUserId, r.contextSnapshot?.firstTurnQueuedInput])).toMatchObject([
      [carrier.id, "succeeded", commenter, { commentIds: [later] }],
    ]);
  }, 60_000);

  realProcessIt.each(["owner", "commenter"])("delivers a later HTTP instruction once after a no-input restart: %s", async author => {
    const sender = author === "owner" ? owner : commenter;
    const postAs = await openBoard();
    const f = await keptConversationTask({ failedAfterTurn: false, realPrior: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const release = await occupySlot();
    await deliver();
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect.soft(carrier).toMatchObject({ status: "queued", responsibleUserId: owner });
    const browser = await postAs.boardKey(sender);
    const { body: { id: later } } = await browser.post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "A separate instruction for the worker." }).expect(201);
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${later}`)))[0];
    await waitForCondition("later wake", async () => Boolean(await receipt()));
    expect.soft(await receipt()).toMatchObject({ requestedByActorId: sender, status: "deferred_issue_execution" });
    inspectSteeringFor = carrier.id;
    await release();
    await drain();
    expect.soft(steerable).toEqual({ automatic: undefined, manual: later });
    const completed = await runs(f.issueId);
    const recovered = completed.find(r => r.id === carrier.id)!;
    expect.soft(recovered, recovered.error ?? "recovered input").toMatchObject({ status: "succeeded", responsibleUserId: owner });
    expect.soft(recovered.contextSnapshot?.wakeCommentIds ?? []).toEqual([]);
    if (sender === owner) {
      // The same person's Send joins the first turn. The seal credits the
      // message so the pending receipt cannot cause a second submission.
      expect(recovered.contextSnapshot?.firstTurnQueuedInput).toMatchObject({ commentIds: [later] });
      expect(completed.filter(r => r.id !== f.priorRunId && r.id !== f.runId).map(r => r.id)).toEqual([carrier.id]);
      const turns = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position('A separate instruction' in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(turns).toEqual([{ id: carrier.id }]);
      return;
    }
    const followupId = (await receipt())?.runId;
    expect.soft(followupId).not.toBe(carrier.id);
    const followup = completed.find(r => r.id === followupId);
    expect.soft(followup).toMatchObject({ status: "succeeded", responsibleUserId: sender, contextSnapshot: { wakeCommentIds: [later] } });
    for (const [run, person] of [[recovered, owner], [followup, sender]] as const) {
      const account = run?.contextSnapshot?.aiConnection as { sessionIdentity?: string } | undefined;
      expect.soft(account?.sessionIdentity?.split(":").slice(0, 2)).toEqual([grantId, person]);
    }
    const submitted = await db.select({ runId: heartbeatRunEvents.runId,
      later: sql<boolean>`position('A separate instruction' in ${heartbeatRunEvents.payload}::text) > 0` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`${heartbeatRunEvents.runId} in (${carrier.id}, ${followupId ?? null})`));
    expect.soft(submitted).toHaveLength(2);
    expect.soft(submitted).toEqual(expect.arrayContaining([{ runId: carrier.id, later: false }, { runId: followupId, later: true }]));
    const identities = await db.select({ runId: runIdentityContexts.runId, messageId: runIdentityContexts.messageId,
      user: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause }).from(runIdentityContexts)
      .where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.status, "accepted"),
        sql`${runIdentityContexts.runId} in (${carrier.id}, ${followupId ?? null})`));
    expect.soft(identities.filter(i => i.runId === carrier.id)).toEqual([
      { runId: carrier.id, messageId: null, user: owner, cause: "restart_recovery" },
    ]);
    expect(identities.filter(i => i.messageId === later)).toEqual([
      { runId: followupId, messageId: later, user: sender, cause: "instruction" },
    ]);
  }, 60_000);

  realProcessIt("Resume of a reaped pre-dispatch Runner attempt refuses without resetting the saved conversation", async () => {
    const postAs = await openBoard();
    // No workspace change: the subsequent ordinary Resume must still use this writer.
    const { first, issueId } = await start("default");
    const saved = await pointer(issueId);
    const lost = randomUUID();
    const controllerStarted = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({ id: lost, companyId, agentId, issueId, runtimeMode: "legacy", status: "running",
      invocationSource: "assignment", triggerDetail: "system", responsibleUserId: owner, executionStage: "preparing",
      controllerBootId: randomUUID(), controllerProcess: { ...currentControllerProcessStamp(), processStartedAt: controllerStarted.toISOString() },
      controllerLeaseExpiresAt: sql`clock_timestamp() - interval '1 millisecond'`, startedAt: new Date(),
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } }, sessionIdBefore: saved.sessionDisplayId,
      contextSnapshot: { issueId, taskId: issueId, executionRetryAccounting: { version: 1,
        failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS, maxTurnContinuations: 0,
        serverRestarts: SERVER_RESTART_RETRY_MAX_ATTEMPTS, serverRestartWindowStartedAt: new Date().toISOString() } } });
    await db.update(issues).set({ executionRunId: lost, status: "blocked" }).where(taskWhere(issueId));
    await heartbeat.reapOrphanedRuns();
    expect((await runs(issueId)).find(r => r.id === lost)).toMatchObject({ status: "failed", errorCode: "process_lost",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    const release = await occupySlot();
    const selected = await postAs(owner, `agents/${agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual",
      reason: "resume_process_lost_run", payload: { issueId, taskId: issueId, resumeFromRunId: lost } });
    await release();
    await drain();
    expect((await runs(issueId)).find(r => r.id === selected)?.contextSnapshot?.resumeFromRunId).toBe(lost);
    expect.soft((await runs(issueId)).find(r => r.id === selected)).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect.soft((await pointer(issueId))?.lastRunId).toBe(first.id);
    expect.soft(await opens()).toHaveLength(1);
    const usable = await manual(issueId);
    expect(usable).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await opens()).at(-1)).toBe(`thread/resume:thread-${first.nativeSessionId}`);
  }, 60_000);

  realProcessIt.each(["explicit", "ordinary", "incompatible", "different workspace", "late refusal", "missing state", "retired owner"] as const)("after a forced-fresh Retry, workspace selection: %s", async choice => {
    pi = choice === "late refusal";
    const { first, issueId } = await start();
    const [initial] = await db.select().from(issues).where(taskWhere(issueId));
    expect(initial!.executionWorkspaceId).toBeTruthy();
    const editor = { actorUserId: owner, companyGuard: companyId,
      workspaceSelectionActor: { type: "board" as const, source: "session" as const, userId: owner, companyIds: [companyId] } };
    await issueService(db).update(issueId, { ...editor, executionWorkspaceSettings: { sharedWorkspaceConcurrency: "serialize" } });
    const receipt = await requestTaskRetry({ db, companyId, issueId, observedRunId: first.id, actorId: owner,
      actorSource: "session", idempotencyKey: randomUUID() });
    expect(receipt.requestId).toBeTruthy();
    await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
    await drain();
    const retry = (await runs(issueId)).at(-1)!;
    expect(retry).toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
    expect(retry.nativeSessionId).not.toBe(first.nativeSessionId);
    await reopen(issueId);
    // The Retry gets an isolated workspace. The same update as a board PATCH returns the task to
    // its original workspace, except in the control that exercises native workspace refusal.
    const restored = await issueService(db).update(issueId, { ...editor,
      executionWorkspaceSettings: choice === "incompatible" ? { sharedWorkspaceConcurrency: "allow" } : null,
      ...(choice !== "different workspace" ? { executionWorkspaceId: initial!.executionWorkspaceId,
        executionWorkspacePreference: initial!.executionWorkspacePreference } : {}),
    });
    expect(restored!.executionWorkspaceId === initial!.executionWorkspaceId).toBe(choice !== "different workspace");
    const explicit = choice !== "ordinary";
    if (choice === "late refusal") await writeFile(`${calls}.refuse`, "refuse");
    if (choice === "retired owner") {
      // A's real process and committed journal prove it ended. Only the journal
      // reaches the new host: the old Runner files are intact but unavailable.
      const state = priorStates.get(first.id)!;
      await cp(join(fixture.current.runtimeRoot, agentId, first.nativeSessionId!, "control-plane"), join(state.root, "control-plane"), { recursive: true });
      await db.update(heartbeatRuns).set({ processPid: state.pid, processGroupId: state.processGroupId, processStartedAt: new Date(state.startedAt) })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, first.id)));
    }
    missingState = choice === "missing state" || choice === "retired owner";
    const before = await pointer(issueId);
    const next = await manual(issueId, explicit ? first.id : undefined);
    if (choice === "late refusal" || missingState) {
      expect.soft(next, next.error ?? "no refusal").toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect.soft((await pointer(issueId))?.lastRunId).toBe(retry.id);
      expect.soft((await pointer(issueId))?.sessionParamsJson).toEqual(before.sessionParamsJson);
      if (choice === "missing state") {
        // The status writer must not turn a rejected attach into a force-fresh successor either.
        const successor = await db.transaction(tx => materializeNativeResumeRefusedContinuation({
          tx: tx as unknown as typeof db, companyId, issueId, agentId, runId: next.id,
        }, "session_state_incompatible"));
        expect.soft(successor).toBeNull();
      }
      expect.soft((await runs(issueId)).map(r => r.id)).toEqual([first.id, retry.id, next.id]);
      expect(await opens()).toEqual([`thread/start:thread-${first.nativeSessionId}`, `thread/start:thread-${retry.nativeSessionId}`,
        ...(choice === "late refusal" ? [`thread/resume:thread-${first.nativeSessionId}`] : [])]);
      return;
    }
    if (choice === "incompatible" || choice === "different workspace") {
      const reason = choice === "incompatible" ? "configuration" : "checkpoint";
      expect(next).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(next.error).toContain(reason);
      const [task] = await db.select().from(issues).where(taskWhere(issueId));
      expect(await taskInterruptionPresentation(db, task!)).toMatchObject({ state: "failed", canRetry: false,
        retryWait: { reason: "native_checkpoint_resume_refused", message: expect.stringContaining(reason) } });
      expect(await pointer(issueId)).toMatchObject({ lastRunId: retry.id, sessionParamsJson: { sessionId: retry.nativeSessionId } });
      expect(await runs(issueId)).toHaveLength(3);
      expect(await opens()).toHaveLength(2);
      return;
    }
    expect(next.status).toBe("succeeded");
    if (explicit) {
      expect(next.contextSnapshot?.resumeFromRunId).toBe(first.id);
      expect.soft(next.contextSnapshot?.resumeSessionParams).toMatchObject({ sessionId: first.nativeSessionId });
      expect.soft((await pointer(issueId)).sessionParamsJson?.sessionId).toBe(first.nativeSessionId);
    }
    expect(next.id).not.toBe(retry.id);
    expect.soft(next.resultJson?.configFreshness).toMatchObject({ session: { reset: !explicit,
      changedCategories: ["workspaceConfig"] } });
    expect.soft(next.nativeSessionId === first.nativeSessionId).toBe(explicit);
    expect(next.nativeSessionId).not.toBe(retry.nativeSessionId);
    expect(await opens()).toEqual([`thread/start:thread-${first.nativeSessionId}`, `thread/start:thread-${retry.nativeSessionId}`,
      `${explicit ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("names a reset rather than resuming a different task's conversation", async () => {
    const another = await start();
    const { first, issueId } = await start();
    const next = await manual(issueId, another.first.id);
    expect.soft(next.contextSnapshot?.resumeSessionParams).toBeUndefined();
    expect(next.id).not.toBe(first.id);
    expect(next.status).toBe("succeeded");
    expect(next.resultJson?.configFreshness).toMatchObject({ session: { reset: true,
      resetReasons: expect.arrayContaining(["the selected run does not belong to this task or conversation"]) } });
    expect(next.nativeSessionId).not.toBe(another.first.nativeSessionId);
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    expect((await opens()).at(-1)).toBe(`thread/start:thread-${next.nativeSessionId}`);
  }, 60_000);

  // Controls: an explicit person reset still starts fresh, and a person's own comment retry keeps its actor.
  realProcessIt("keeps an explicit person reset fresh and a person's own retry actor", async () => {
    const reset = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed" });
    await db.delete(issueRecoveryActions).where(holdWhere(reset.actionId));
    await occupySlot();
    const personWake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: commenter,
      payload: { issueId: reset.issueId, commentId: reset.commentId },
      contextSnapshot: { issueId: reset.issueId, taskId: reset.issueId, wakeReason: "issue_commented",
        commentId: reset.commentId, wakeCommentId: reset.commentId, forceFreshSession: true } });
    await heartbeat.drainActiveRunExecutions();
    expect(personWake, "the person's explicit fresh run").toBeDefined();
    if (personWake) {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, personWake.id)));
      expect(run!.contextSnapshot?.forceFreshSession).toBe(true);
      expect(run!.responsibleUserId).toBe(commenter);
    }
    // The person's own comment retry (non-system wake) is still requested on their behalf.
    const own = await keptConversationTask({ failedAfterTurn: false,
      wake: { actorType: "user", actorId: commenter, reason: "issue_commented" } });
    const ownRetry = await requestInterruptedNativeTurnRetry(db, own.runId);
    expect(ownRetry).toMatchObject({ requested: true });
    const [ownReceipt] = await db.select().from(agentWakeupRequests).where(wakeWhere((ownRetry as { requestId: string }).requestId));
    expect(ownReceipt?.requestedByActorId).toBe(commenter);
  }, 60_000);
});
