// Fork: each suite owns its database, transports and per-case state.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { hashPassword } from "better-auth/crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import {
  agentApiKeys, agents, agentTaskSessions, agentWakeupRequests, authAccounts, authUsers,
  companies, companyMemberships, createDb, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { createApp } from "../../app.js";
import type { Config } from "../../config.js";
import { createBetterAuthInstance, createBetterAuthHandler, resolveBetterAuthSession } from "../../auth/better-auth.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { fakeCodexAppServer, nativeRestartFixture, waitForCondition } from "./native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { findNativeSessionResumeRun } from "../../services/native-runtime/native-session-resume.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { boardAuthService } from "../../services/board-auth.js";
import { aiConnectionService } from "../../services/ai-connections.js";
import { createDecisionWakeOriginAgent } from "../../services/decision-wakeup.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { appendHeartbeatRunEvent } from "../../services/heartbeat-run-events.js";
import { createHeartbeatRunState } from "../../services/heartbeat/run-state.js";
import { holdAgentStarts } from "./hold-agent-starts.fork.js";
import { issueService } from "../../services/issues.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { requestInterruptedNativeTurnRetry } from "../../services/heartbeat/restart-interrupted-turn.js";

export function useRestartRecovery() {
  const fixture = nativeRestartFixture();
  let db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, owner: string, commenter: string, grantId: string, calls: string;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let api: Awaited<ReturnType<typeof createApp>> | undefined;
  let prelaunchFailure: "upload" | "restart" | null;
  let stageError: string;
  let afterClaim: ((id: string) => Promise<void>) | undefined;
  let beforeSelection: typeof afterClaim;
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];

  beforeEach(async () => {
    const { temporary, runtimeRoot } = fixture.current;
    db = createDb(temporary.connectionString);
    resetBacklogContinuationPacingForTests(db);
    if (companyId) await db.update(agents).set({ status: "paused" }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    companyId = randomUUID(); agentId = randomUUID(); owner = randomUUID(); commenter = randomUUID();
    const root = join(runtimeRoot, agentId), proxy = join(root, "local-provider"), reply = join(root, "result.json");
    calls = join(root, "opens");
    afterClaim = undefined;
    beforeSelection = undefined;
    prelaunchFailure = null;
    stageError = "Boat signed upload failed";
    await mkdir(root);
    await db.insert(authUsers).values([owner, commenter].map(id => ({ id, name: id, email: `${id}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() })));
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
    // Give the deterministic peer a distinct thread per native session and record the wire calls.
    await writeFile(proxy, `#!${process.execPath}
const thread = process.argv[2];
const child = require('node:child_process').spawn(${JSON.stringify(fakeCodexAppServer)},
  ['--state-file', ${JSON.stringify(root)}+'/'+thread+'.json', '--terminal-result-file', ${JSON.stringify(reply)}, '--durable-turn-ids'],
  {stdio:['pipe','pipe','inherit']});
const {createInterface} = require('node:readline');
createInterface({input:child.stdout}).on('line', line => {
  if (JSON.parse(line).method === 'turn/completed' && require('node:fs').existsSync(${JSON.stringify(calls)}+'.fail')) {
    const frame = JSON.parse(line); frame.params.turn.status = 'failed'; line = JSON.stringify(frame);
  }
  process.stdout.write(line.replaceAll('codex-thread-1', thread).replaceAll('provider-', 'prv1-')+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {method, params} = JSON.parse(line);
  if (method === 'thread/start' || method === 'thread/resume') require('node:fs').appendFileSync(${JSON.stringify(calls)}, method+':'+(params.threadId ?? thread)+'\\n');
  if (method === 'turn/start') {
    require('node:fs').appendFileSync(${JSON.stringify(calls)}+'.turns', params.threadId+'\\n');
    const text = JSON.stringify(params.input);
    const counts = ['Remember the amber notebook.', 'Follow the first note.', 'Follow the second note.'].map(s => text.split(s).length - 1);
    require('node:fs').appendFileSync(${JSON.stringify(calls)}+'.counts', JSON.stringify(counts)+'\\n');
  }
  child.stdin.write(line.replaceAll(thread, 'codex-thread-1').replaceAll('prv1-', 'provider-')+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));\n`, { mode: 0o700 });
    heartbeat = heartbeatService(db, { beforeRunAttempt: async id => afterClaim?.(id),
      beforeNativeRuntimeSelection: async id => beforeSelection?.(id), nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const opened = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        const { revision, criteria } = execution.completionContract.contract;
        await writeFile(reply, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Checked.",
          completionClaim: { contractRevision: revision, objectiveSatisfied: true,
            criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          // Fail the transport after real session selection but before the Runner starts.
          if (prelaunchFailure === "restart") throw new Error("runner_remote_process_identity_unavailable");
          if (prelaunchFailure === "upload") throw new Error(stageError);
          const normalizedSessionId = execution.session.normalizedSessionId!;
          const bundle = createRunnerdCodexTransport({ runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: proxy,
            codexArgs: [`thread-${normalizedSessionId}`], stateDirectory: join(root, normalizedSessionId),
            lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
            providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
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
    if (api) { await api.locals.paperclipShutdown(); api = undefined; }
    vi.unstubAllEnvs();
  });

  async function drain() {
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    for (const bundle of transports.splice(0)) await bundle.transport.close();
  }
  const opens = async () => (await readFile(calls, "utf8")).trim().split("\n");
  const runs = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt));
  const wakeWhere = (id: string) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
  const taskWhere = (id: string) => and(eq(issues.companyId, companyId), eq(issues.id, id));
  const taskWakes = (issueId: string) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const exitEvent = (runId: string, seq: number) => ({ companyId, runId, agentId, eventType: "native.remote_runner_recovery_failed",
    stream: "system", level: "warn", message: "Runner is gone", seq,
    payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: false } } });

  async function openBoard(userId: string, namedKey = false) {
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
    if (namedKey) {
      const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Recovery" });
      return request.agent(api).set("Origin", origin).set("Authorization", `Bearer ${token}`);
    }
    const password = randomUUID();
    await db.insert(authAccounts).values({ id: randomUUID(), issuer: "local:credential", accountId: userId, providerId: "credential",
      userId, password: await hashPassword(password), createdAt: new Date(), updatedAt: new Date() });
    const browser = request.agent(api).set("Origin", origin);
    await browser.post("/api/auth/sign-in/email").send({ email: `${userId}@example.test`, password }).expect(200);
    return browser;
  }

  // A busy agent holds back its other runs, but no longer what a person wrote. Both wait until the slot is given back.
  async function occupySlot() {
    const start = await holdAgentStarts(db, agentId);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    return async () => {
      // The HTTP app dispatches even a coalesced wake after its receipt commits.
      // Keep the slot occupied until that dispatch has finished: only the
      // fixture heartbeat below has the local provider for the queued turn.
      await heartbeat.drainActiveRunExecutions();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, busy!.id)));
      await start();
    };
  }

  async function taskDirectory(issueId: string) {
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    const cwd = join(fixture.current.runtimeRoot, issueId);
    await mkdir(cwd);
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId,
      mode: "isolated_workspace", strategyType: "isolated_workspace", name: "Task files", status: "active", cwd,
      providerType: "local_fs", providerRef: cwd }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id, executionWorkspacePreference: "reuse_existing",
      executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "project_primary" } } }).where(taskWhere(issueId));
  }

  // The first turn publishes a real task pointer. Model the next run's
  // durable interruption either before dispatch or after a provider turn.
  async function interrupted(input: { actor: string; writer?: string; owed?: boolean; hold?: boolean; owned?: boolean; afterTurn?: string;
    afterFirst?: (issueId: string, databaseUrl: string) => Promise<void> }) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Long conversation task", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, statusVersion: 4 });
    if (input.owned) await taskDirectory(issueId);
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: input.writer ?? owner, payload: { issueId, taskId: issueId } });
    await drain();
    await input.afterFirst?.(issueId, fixture.current.temporary.connectionString);
    const prior = (await runs(issueId)).at(-1)!;
    expect(prior.status, prior.error ?? "first turn").toBe("succeeded");
    expect(prior.nativeSessionId).toBeTruthy();
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: commenter,
      body: "The latest person input on this task." }).returning();
    const reason = input.owed ? "issue_commented" : "issue_assigned";
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason, status: "finished", requestedByActorType: input.owed ? "user" : "system", requestedByActorId: input.owed ? commenter : null,
      payload: { issueId, ...(input.owed ? { commentId: comment!.id } : {}) } }).returning();
    const errorCode = input.afterTurn ?? "native_session_interrupted";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
      wakeupRequestId: wake!.id, invocationSource: input.owed ? "automation" : "assignment", triggerDetail: input.owed ? "manual" : "system",
      responsibleUserId: input.actor, contextSnapshot: { issueId, taskId: issueId, wakeReason: reason,
        ...(input.owed ? { wakeCommentId: comment!.id, commentId: comment!.id } : {}) },
      sessionIdBefore: prior.nativeSessionId, nativePhase: "terminal_failure", errorCode,
      error: "runner_remote_process_identity_unavailable", nextEventSeq: input.afterTurn ? 3 : 2, startedAt: new Date(), finishedAt: new Date() });
    if (input.owned) {
      const [task] = await db.select().from(issues).where(taskWhere(issueId));
      expect(task?.executionWorkspaceId).toBeTruthy();
      await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, provider: "local",
        status: "released", leasePolicy: "ephemeral", executionWorkspaceId: task!.executionWorkspaceId,
        releasedAt: new Date(), cleanupStatus: "success" });
    }
    await db.update(agentWakeupRequests).set({ runId }).where(wakeWhere(wake!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: errorCode, recoveryState: "blocked" });
    if (input.afterTurn) {
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId, agentId, eventType: "turn.started", level: "info", message: "turn started", stream: "provider", seq: 1, payload: { turnId: "turn-1" } },
        { ...exitEvent(runId, 2), payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: true } } },
      ]);
    } else await db.insert(heartbeatRunEvents).values(exitEvent(runId, 1));
    if (input.hold) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3,
      evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } });
    return { issueId, runId, prior, commentId: comment!.id };
  }
  type Source = Awaited<ReturnType<typeof interrupted>>;

  async function record(f: Source) {
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }

  async function retry(runId: string, actor: string) {
    const requested = await requestInterruptedNativeTurnRetry(db, runId);
    expect(requested).toMatchObject({ requested: true });
    const id = (requested as { requestId: string }).requestId;
    const [receipt] = await db.select().from(agentWakeupRequests).where(wakeWhere(id));
    expect.soft(receipt?.requestedByActorId).toBe(actor);
    await heartbeat.resumeTaskRetry(companyId, id);
    return id;
  }

  async function park(f: Pick<Source, "issueId" | "commentId">) {
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: commenter,
      payload: { issueId: f.issueId, commentId: f.commentId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeCommentId: f.commentId, commentId: f.commentId, wakeCommentIds: [f.commentId], wakeReason: "issue_commented", source: "issue.comment" } } });
  }

  // The local backend has no remote lease recovery worker. Settle its
  // retryable coordinator and release the test lease as on the stopped box.
  async function settlePrelaunchFailure(issueId: string, runId: string) {
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, recoveryState: "blocked" })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null })
      .where(and(taskWhere(issueId), eq(issues.executionRunId, runId)));
  }

  async function lostUpload(actor: string, losses: number, taskOwned = false, withHistory = false, beforeFailure?: string, secondWriter = false) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue after staging", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    if (taskOwned) await taskDirectory(issueId);
    if (withHistory) await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: actor,
      body: "Remember the amber notebook." });
    const open = async () => {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
        requestedByActorType: "user", requestedByActorId: actor, payload: { issueId, taskId: issueId } });
      await drain();
    };
    await open();
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    if (secondWriter) {
      await open();
      await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    }
    if (beforeFailure) await issueService(db).addComment(issueId, beforeFailure, { userId: commenter }, { authorType: "user" });
    prelaunchFailure = "upload";
    await open();
    prelaunchFailure = null;
    const history = await runs(issueId);
    expect(history).toHaveLength(secondWriter ? 3 : 2);
    const prior = history.at(-2)!, lost = history.at(-1)!;
    expect(prior.status).toBe("succeeded");
    expect(lost).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", error: stageError,
      nativeSessionId: prior.nativeSessionId, sessionIdAfter: null, runnerProfileJson: { sessionCheckpoint: {
        identity: { runId: lost.id, sessionId: prior.nativeSessionId }, cursor: null, terminal: null, activeTurnId: null } } });
    const pointer = await createHeartbeatRunState(db).getTaskSession(companyId, agentId, "paperclip_runner", issueId);
    expect(pointer).toMatchObject({ lastRunId: prior.id, sessionParamsJson: { sessionId: prior.nativeSessionId } });
    expect(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`,
      ...(secondWriter ? [`thread/resume:thread-${prior.nativeSessionId}`] : [])]);
    await settlePrelaunchFailure(issueId, lost.id);
    let runId = lost.id;
    // Each additional failure is the previous loss's own recorded recovery.
    for (let n = 1; n < losses; n++) {
      const release = await occupySlot();
      const ended = (await runs(issueId)).at(-1)!.finishedAt!;
      const wait = await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused", now: ended });
      expect(wait.kind).toBe("backoff");
      if (wait.kind !== "backoff") throw new Error("the upload was retried immediately");
      expect(wait.retryAt.getTime() - ended.getTime()).toBeGreaterThanOrEqual(30_000 * 2 ** (n - 1));
      if (losses === 4) {
        // The local fixture settles the coordinator above. Project that end onto
        // the run too, so the disposition worker writes its real retry date.
        await db.update(heartbeatRuns).set({ nativePhase: "terminal_failure" })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        await settleUnrecoverableExecutions(db, ended);
        const [held] = await db.select({ next: sql<string>`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}'` })
          .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
            sql`${issueRecoveryActions.evidence}->>'runId' = ${runId} and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'backoff'`));
        expect.soft(Number(held?.next), `recorded upload retry ${n}`).toBe(wait.retryAt.getTime());
      }
      expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused", now: wait.retryAt }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      prelaunchFailure = "upload";
      await release();
      await drain();
      prelaunchFailure = null;
      const again = (await runs(issueId)).at(-1)!;
      expect(again).toMatchObject({ status: "failed", retryOfRunId: runId, errorCode: "native_session_interrupted",
        error: "Boat signed upload failed", nativeSessionId: prior.nativeSessionId, sessionIdAfter: null,
        runnerProfileJson: { sessionCheckpoint: { identity: { runId: again.id, sessionId: prior.nativeSessionId }, cursor: null } } });
      expect(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`]);
      await settlePrelaunchFailure(issueId, again.id);
      runId = again.id;
    }
    return { issueId, runId, prior, pointerId: pointer!.id, earlier: lost.id, open };
  }

  async function peerSend(issueId: string) {
    const peer = randomUUID(), runId = randomUUID(), other = randomUUID(), key = randomUUID();
    await db.insert(agents).values({ id: peer, companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
    await db.insert(agentApiKeys).values({ agentId: peer, companyId, responsibleUserId: commenter,
      keyHash: createHash("sha256").update(key).digest("hex"), name: "Peer" });
    await db.insert(issues).values({ id: other, companyId, title: "Peer task", status: "in_progress", assigneeAgentId: peer, responsibleUserId: commenter });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: peer, issueId: other, invocationSource: "assignment",
      status: "running", startedAt: new Date(), responsibleUserId: commenter, contextSnapshot: { issueId: other } });
    await openBoard(owner, true);
    const sent = await request(api!).post(`/api/issues/${issueId}/comments`).set("Authorization", `Bearer ${key}`)
      .set("X-Paperclip-Run-Id", runId).send({ body: "Inspect the peer ledger." });
    expect(sent.status, sent.body.error).toBe(201);
    expect(sent.body.authorAgentId).toBe(peer);
    await waitForCondition("the peer wakes the assigned agent", async () => (await taskWakes(issueId))
      .some(w => w.payload?.commentId === sent.body.id && w.runId != null));
    return sent.body.id as string;
  }

  async function sendAfterClaim(issueId: string, carrierId: string, author: string, browser: Awaited<ReturnType<typeof openBoard>>) {
    const text = "Include last Thursday's ledger too.";
    let later: string | undefined;
    afterClaim = async id => {
      if (id !== carrierId) return;
      const [running] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
      expect(running?.status).toBe("running");
      const sent = await browser.post(`/api/issues/${issueId}/comments`).send({ body: text }).expect(201);
      later = sent.body.id;
      await waitForCondition("Send behind claimed turn", async () => (await taskWakes(issueId))
        .some(w => w.status === "deferred_issue_execution" && w.payload?.commentId === later));
    };
    await drain();
    await drain();
    expect(later).toBeTruthy();
    const submitted = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect.soft(submitted).toEqual([{ id: carrierId }]);
    const carrier = (await runs(issueId)).find(r => r.id === carrierId)!;
    expect.soft(carrier).toMatchObject({ status: "succeeded", responsibleUserId: author });
    expect.soft(carrier.contextSnapshot?.firstTurnQueuedInput).toMatchObject({ commentIds: [later] });
    const account = carrier.contextSnapshot?.aiConnection as { sessionIdentity?: string } | undefined;
    expect(account?.sessionIdentity?.split(":").slice(0, 2)).toEqual([grantId, author]);
  }

  // Fork: drive the two actual Retry routes and the held-work check. A
  // queued keep is not evidence of a resume. All cases check the wire.
  function checkRetryWriter(carrier: typeof heartbeatRuns.$inferSelect, writer: typeof heartbeatRuns.$inferSelect) {
    const preTurn = carrier.contextSnapshot?.preTurnRetrySession;
    const pinned = carrier.runnerProfileJson?.personRetryCheckpoint;
    if (preTurn != null) {
      expect(preTurn).toMatchObject({ receivingRunId: carrier.id, lastRunId: writer.id, sessionId: writer.nativeSessionId });
      expect(pinned).toBeUndefined();
      expect(carrier.contextSnapshot?.forceFreshSession).toBeUndefined();
    } else {
      expect(carrier.contextSnapshot?.forceFreshSession).toBe(true);
      expect(pinned).toMatchObject({ writerId: writer.id });
    }
  }
  const restoreSteps = ["snapshot_lookup", "snapshot_download", "sandbox_restore"];
  const downloads = ["download", "download refused", "download deadline", "download other"];
  const between = ["A between uploads", "B between uploads"];
  const common = ["upload", "lease", "settled", "messages", "accepted", "late work", "work after claim", "board", "identity stopped", ...downloads, ...between];
  const taskControls = ["late writer event", "identity unbound", "identity missing", "new conversation", "stop", "reset", "new writer", "changed account",
    "without copy", "handover", "two uploads", "double press", "earlier work", "earlier late work", "restore unknown", "forced reset", "superseded",
    "identity remote", "lost Retry", "lease fresh", "legacy claim", "checkpoint refused", "reconciliation", "provider crash",
    "bad receipt", "changed source", "late copy", ...restoreSteps];
  const automatic = ["late writer event", "settled", ...downloads, "identity stopped", "two uploads", "earlier work", "late download work", "lease fresh",
    "forced reset", "lost Retry", ...restoreSteps, ...between, "A before held restore", "B before held restore"];
  async function checkContinuation({ route, cause }: { route: string; cause: string }) {
    const author = cause === "messages" ? commenter : owner;
    if (downloads.includes(cause) || cause === "late download work" || cause === "late writer event") {
      const suffix = { "download refused": ": the transfer was refused", "download deadline": ": deadline reached",
        "download other": ": unknown" }[cause];
      stageError = `Boat signed download failed${suffix ?? ""}`;
    }
    if (cause.startsWith("identity")) stageError = "runner_remote_process_identity_unavailable";
    const f = await lostUpload(author, 1, true, cause === "messages", undefined, cause === "new writer");
    const { issueId, prior } = f;
    const atPress = cause === "new writer" ? (await runs(issueId))[0]! : prior;
    // The second real writer's pointer publication lands after the press.
    const publish = (lastRunId: string) => db.update(agentTaskSessions).set({ lastRunId })
      .where(and(eq(agentTaskSessions.id, f.pointerId), eq(agentTaskSessions.companyId, companyId)));
    if (cause === "new writer") await publish(atPress.id);
    let runId = f.runId;
    const repeated = ["two uploads", "earlier work", "earlier late work", "lost Retry", ...between].includes(cause);
    const earlierTurn = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId, eventType: "turn.started",
      stream: "provider", level: "info", message: "An earlier turn started" });
    // Commit visible history before its wake. An independent second loss
    // must not hide a different author's note from the eventual Retry.
    const historyNote = between.includes(cause) || cause.endsWith("before held restore") ? "Follow the first note." : null;
    if (historyNote) await issueService(db).addComment(issueId, historyNote,
      { userId: cause.startsWith("A ") ? owner : commenter }, { authorType: "user" });
    const browser = route !== "held" || cause === "lost Retry" ? await openBoard(author, true) : undefined;
    if (repeated) {
      prelaunchFailure = "upload";
      if (cause === "lost Retry") {
        const release = await occupySlot();
        await browser!.post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
        const queued = (await runs(issueId)).at(-1)!;
        checkRetryWriter(queued, prior);
        expect(queued.contextSnapshot).toMatchObject({ wakeReason: "task_retry", previousRunId: runId });
        await release();
        await drain();
      } else await f.open();
      prelaunchFailure = null;
      const second = (await runs(issueId)).at(-1)!;
      expect(second.id).not.toBe(f.runId);
      if (cause === "lost Retry") {
        if (second.contextSnapshot?.preTurnRetrySession) checkRetryWriter(second, prior);
        else {
          expect(second.contextSnapshot?.forceFreshSession).toBe(false);
          expect(second.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
        }
      }
      expect(second).toMatchObject({ status: "failed", error: "Boat signed upload failed", nativeSessionId: prior.nativeSessionId,
        runnerProfileJson: { sessionCheckpoint: { identity: { runId: second.id } } } });
      await settlePrelaunchFailure(issueId, second.id);
      runId = second.id;
      if (cause === "earlier work") await earlierTurn();
    }
    const source = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const turn = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: "turn.accepted",
      stream: "provider", level: "info", message: "The provider accepted a turn" });
    if (cause === "accepted") await turn();
    const oldReceipt = ["legacy claim", "bad receipt", "changed source", "late copy"].includes(cause);
    if (oldReceipt) {
      await db.update(heartbeatRuns).set({ error: "Boat signed download failed",
        runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'failedBeforeProviderTurn'` }).where(source);
      await db.update(nativeRunFinalizations).set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'beforeFirstTurn'` })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    }
    if (cause === "forced reset" || cause === "lease fresh") await db.update(heartbeatRuns).set({
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"forceFreshSession":true}'::jsonb`,
    }).where(source);
    if (cause === "superseded") await db.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('freshContinuationSupersededAt', clock_timestamp())`,
    }).where(source);
    const restore = restoreSteps.includes(cause) || cause === "restore unknown" || cause.endsWith("before held restore");
    if (restore) {
      const step = cause === "restore unknown" ? "after_turn" : cause.endsWith("before held restore") ? "snapshot_download" : cause;
      await db.update(heartbeatRuns).set({ errorCode: "remote_workspace_restore_failed",
        error: `remote_workspace_restore_failed: step=${step}; remote_workspace_operation_failed: operation=upload transport=provider_error`,
      }).where(source);
      await db.update(nativeRunFinalizations).set({ failureCode: "remote_workspace_restore_failed" })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    }
    if (cause === "without copy") await db.update(heartbeatRuns).set({ nativeSessionId: null,
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'sessionCheckpoint' - 'nativeExecutionInput'`,
    }).where(source);
    if (cause === "stop") {
      const now = new Date();
      await db.update(heartbeatRuns).set({ errorCode: "native_runner_process_exited", resultJson: {
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        personStop: { requestedAt: now.toISOString(), userId: author, returned: [randomUUID()] },
      } }).where(source);
      expect(await heartbeat.scheduleBoundedRetry(runId, { now, random: () => 0 }))
        .toMatchObject({ outcome: "not_scheduled", errorCode: "person_stopped" });
      expect(await runs(issueId)).toHaveLength(2);
      return;
    }
    const alternateCode: Record<string, string> = { lease: "controller_lease_lost", "lease fresh": "controller_lease_lost",
      handover: "native_warm_owner_handover_timeout", "checkpoint refused": "native_checkpoint_resume_refused",
      reconciliation: "native_continuation_requires_reconciliation", "provider crash": "native_provider_process_crashed" };
    const code = alternateCode[cause];
    if (code) {
      await db.update(heartbeatRuns).set({ errorCode: code, error: code }).where(source);
      await db.update(nativeRunFinalizations).set({ failureCode: code })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    }
    if (cause.startsWith("identity")) {
      const [lease] = await db.update(environmentLeases).set({ provider: "fixture", providerLeaseId: randomUUID() })
        .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId))).returning();
      if (cause === "identity remote") {
        // A stopped remote lease with a committed, task-owned save.
        const workspaceId = lease!.executionWorkspaceId!, snapshotId = randomUUID(), operationId = randomUUID();
        const metadata = { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId, source: { kind: "empty" },
          location: null, writerRunId: null, dirty: false };
        await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: metadata } })
          .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId)));
        await db.insert(workspaceOperations).values({ id: operationId, companyId, issueId, heartbeatRunId: prior.id,
          executionWorkspaceId: workspaceId, phase: "remote_workspace_snapshot", status: "succeeded", finishedAt: new Date() });
        await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
          sourceOperationId: operationId, sourceRunId: prior.id, generation: 1, epoch: 1, status: "committed", sha256: "a".repeat(64) });
        const reference = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: lease!.id,
          providerLeaseId: lease!.providerLeaseId, remoteCwd: "/fixture/saved-work", epoch: 1, state: "saved", snapshotId };
        await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ remoteWorkspace: reference })}::jsonb` }).where(source);
      }
      if (cause !== "identity missing") {
        const receipt = remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" });
        await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: cause === "identity unbound"
          ? { ...receipt, runId: randomUUID() } : receipt } }).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, lease!.id)));
      }
    }
    let holdId: string | undefined;
    if (route === "held" || ["settled", "messages", "board", "double press", ...downloads].includes(cause) || repeated || cause.startsWith("identity") || restore) {
      await db.update(issues).set({ status: "blocked" }).where(taskWhere(issueId));
      const holds = await db.update(issueRecoveryActions).set(cause === "board" || (cause === "identity stopped" && route !== "held")
        ? { status: "active", ownerType: "board", cause: "native_session_interrupted", evidence: { runId } }
        : { status: "resolved", outcome: "blocked", resolvedAt: new Date(), ownerType: "system",
          cause: "native_continuation_requires_reconciliation", evidence: { runId,
            originalFailureCode: restore ? "remote_workspace_restore_failed" : "native_session_interrupted",
            automaticRecovery: { runId, policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" },
            systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" }, workspaceRecovery: { status: "recovered" } } })
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
          sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`)).returning();
      expect(holds).toHaveLength(1);
      holdId = holds[0]!.id;
    }
    const ids: string[] = [];
    if (cause === "messages") for (const body of ["Follow the first note.", "Follow the second note."]) {
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: author, body });
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: author,
        payload: { issueId, commentId, executionWait: { reason: "execution_recovery", recoveryActionId: holdId }, _paperclipWakeContext: { issueId, taskId: issueId,
          wakeCommentId: commentId, commentId, wakeCommentIds: [commentId], wakeReason: "issue_commented", source: "issue.comment" } } });
      ids.push(commentId);
    }
    const release = await occupySlot();
    if (route === "held") {
      await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "todo" });
      // A refused transfer is spaced: the held continuation is due at its own time, not before.
      const due = await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" });
      expect(due.kind === "backoff" ? await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery", now: due.retryAt }) : due)
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    } else {
      if (!browser) throw new Error("Retry requires a signed-in person");
      const idempotencyKey = randomUUID();
      const response = cause === "new conversation" ? await browser.post(`/api/agents/${agentId}/wakeup`).send({
        source: "on_demand", triggerDetail: "manual", reason: "manual", forceFreshSession: true, payload: { issueId },
      }) : route === "task" ? await browser.post(`/api/issues/${issueId}/retry`)
        .send({ idempotencyKey, observedRunId: runId }) : await browser.post(`/api/agents/${agentId}/wakeup`)
        .send({ source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: runId,
          payload: { issueId }, idempotencyKey: randomUUID() });
      expect(response.status, response.body.error ?? response.body.message).toBe(202);
      if (cause === "double press") await browser.post(`/api/issues/${issueId}/retry`).send({ idempotencyKey, observedRunId: runId }).expect(202);
    }
    if (cause === "identity missing" || cause === "identity unbound") {
      expect(await runs(issueId)).toHaveLength(2);
      expect(await opens()).toHaveLength(1);
      await release();
      return;
    }
    const carrier = (await runs(issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    if (route !== "held") {
      if (oldReceipt) expect(carrier.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
      if (carrier.contextSnapshot?.preTurnRetrySession || carrier.runnerProfileJson?.personRetryCheckpoint) checkRetryWriter(carrier, atPress);
      else expect(carrier.contextSnapshot?.forceFreshSession).toBe(true);
    }
    const keep = ["upload", "lease", "handover", "settled", "messages", "without copy", "board", "two uploads", "double press",
      ...downloads, "late writer event", "lost Retry", "restore unknown", "reconciliation", ...restoreSteps].includes(cause)
      || (cause === "identity stopped" && route !== "task") || (historyNote !== null && cause.startsWith("A "));
    if (cause === "earlier work" && route !== "held") {
      expect(carrier.contextSnapshot?.forceFreshSession).toBe(true);
      expect(carrier.contextSnapshot?.preTurnRetrySession).toBeUndefined();
      expect(carrier.runnerProfileJson?.personRetryCheckpoint).toBeUndefined();
    }
    if (cause === "earlier late work") await earlierTurn();
    if (cause === "late work" || cause === "late download work") await turn();
    if (cause === "work after claim") afterClaim = async id => { if (id === carrier.id) await turn(); };
    if (cause === "late writer event") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: prior.id,
      eventType: "turn.started", stream: "provider", level: "info", message: "The previous writer began a later turn." });
    if (cause === "legacy claim") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'personRetryCheckpoint'` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, carrier.id)));
    if (cause === "bad receipt") await db.update(agentWakeupRequests).set({ requestedByActorId: commenter })
      .where(wakeWhere(carrier.wakeupRequestId!));
    if (cause === "changed source") await db.update(heartbeatRuns).set({ errorCode: "native_checkpoint_resume_refused" }).where(source);
    if (cause === "late copy") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', '42'::jsonb)`,
    }).where(source);
    if (cause === "reset") await createHeartbeatRunState(db).clearTaskSessions(companyId, agentId, { taskKey: issueId });
    if (cause === "new writer") await publish(prior.id);
    if (cause === "changed account") await db.update(agentTaskSessions).set({
      sessionParamsJson: sql`${agentTaskSessions.sessionParamsJson} || jsonb_build_object('paperclipAiCredentialIdentity', gen_random_uuid())`,
    }).where(and(eq(agentTaskSessions.id, f.pointerId), eq(agentTaskSessions.companyId, companyId)));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: prior.nativeSessionId!,
      currentRunId: carrier.id, beforeCreatedAt: carrier.createdAt });
    // With a non-local stopped lease but only a local directory, the task
    // Retry still needs workspace isolation. No session rule can bypass it.
    if (cause === "identity stopped" && route === "task") {
      checkRetryWriter(carrier, prior);
    }
    if (cause === "identity remote") {
      // The local test Runner cannot execute a remote-only directory. Prove
      // this separate admission shape without bypassing environment selection.
      expect(selected?.id).toBe(prior.id);
      checkRetryWriter(carrier, prior);
      await release();
      return;
    }
    if (keep) expect.soft(selected?.id).toBe(prior.id);
    await release();
    await drain();
    const all = await runs(issueId);
    expect(all).toHaveLength(repeated || cause === "new writer" ? 4 : 3);
    // "reset" and "changed account" are answered by this same Retry, in a new conversation. After a reset there is no saved conversation left to
    // protect. The changed account does not let the person go on in it. The next Retry would have begun a new one in both cases.
    if (["new writer", "late download work", "late work", "work after claim", "earlier late work"].includes(cause)) {
      expect(all.at(-1)).toMatchObject({ id: carrier.id, status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(await opens()).toHaveLength(cause === "new writer" ? 2 : 1);
      const holds = await db.select({ owner: issueRecoveryActions.ownerType, cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active")));
      expect(holds).toMatchObject([{ owner: "board", cause: "native_checkpoint_resume_refused" }]);
      const client = browser ?? await openBoard(author, true);
      const unlock = await occupySlot();
      await client.post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: carrier.id }).expect(202);
      await unlock();
      await drain();
      const retried = (await runs(issueId)).at(-1)!;
      expect(retried).toMatchObject({ status: "succeeded", responsibleUserId: author });
      if (cause === "new writer") checkRetryWriter(retried, prior);
      expect(retried.nativeSessionId === prior.nativeSessionId).toBe(cause === "new writer");
      expect((await opens()).at(-1)).toBe(`${cause === "new writer" ? "thread/resume" : "thread/start"}:thread-${retried.nativeSessionId}`);
      return;
    }
    if (ids.length) {
      expect.soft(all.at(-1)?.contextSnapshot?.wakeCommentIds).toEqual(ids);
      const counts = (await readFile(calls + ".counts", "utf8")).trim().split("\n").map(line => JSON.parse(line));
      // A fresh opening also renders the old note as the original request
      // and in the brief. Only one contextual copy may remain on resume.
      expect.soft(counts).toEqual([[3, 0, 0], [1, 1, 1]]);
      for (const body of ["Follow the first note.", "Follow the second note."]) {
        const delivered = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
          eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
          sql`position(${body} in ${heartbeatRunEvents.payload}::text) > 0`));
        expect.soft(delivered).toEqual([{ run: carrier.id }]);
      }
    }
    const next = all.at(-1)!;
    if (historyNote) {
      const delivered = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${historyNote} in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(delivered).toEqual([{ run: carrier.id }]);
    }
    expect(next).toMatchObject({ id: carrier.id, status: "succeeded", responsibleUserId: author,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${author}:`) } } });
    if (!keep) {
      if (cause === "earlier work" && route !== "held") {
        const markers = await db.select({ body: issueComments.body }).from(issueComments).where(and(
          eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system"),
          sql`${issueComments.metadata}->>'sourceRunId' = ${carrier.id}`));
        expect(markers).toEqual([{ body: expect.stringContaining("New session") }]);
      }
      expect(next.nativeSessionId).not.toBe(prior.nativeSessionId);
      expect((await opens()).slice(1)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
      return;
    }
    expect.soft(next.nativeSessionId).toBe(prior.nativeSessionId);
    expect.soft(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`, `thread/resume:thread-${prior.nativeSessionId}`]);
    expect((await readFile(calls + ".turns", "utf8")).trim().split("\n")).toEqual([
      `thread-${prior.nativeSessionId}`, `thread-${prior.nativeSessionId}`,
    ]);
  }

  return {
    current: () => ({ db, companyId, agentId, owner, commenter, grantId, calls, heartbeat }),
    get api() { return api; },
    set prelaunchFailure(value: typeof prelaunchFailure) { prelaunchFailure = value; },
    set afterClaim(value: typeof afterClaim) { afterClaim = value; },
    set beforeSelection(value: typeof beforeSelection) { beforeSelection = value; },
    drain, opens, runs, wakeWhere, taskWhere, taskWakes, exitEvent, openBoard, occupySlot, taskDirectory,
    interrupted, record, retry, park, settlePrelaunchFailure, lostUpload, peerSend, sendAfterClaim,
    common, taskControls, automatic, checkContinuation, checkRetryWriter,
  };
}
