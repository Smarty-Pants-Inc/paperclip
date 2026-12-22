// Fork: recovery may keep a verified checkpoint, never change the requester.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and session publication.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { hashPassword } from "better-auth/crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import {
  agents, agentTaskSessions, agentWakeupRequests, authAccounts, authUsers, companies, companyMemberships, principalPermissionGrants,
  createDb, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations,
} from "@paperclipai/db";
import { createApp } from "../../app.js";
import { createBetterAuthInstance, createBetterAuthHandler, resolveBetterAuthSession } from "../../auth/better-auth.js";
import type { Config } from "../../config.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { findNativeSessionResumeRun } from "../native-runtime/native-session-resume.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { boardAuthService } from "../board-auth.js";
import { aiConnectionService } from "../ai-connections.js";
import { currentControllerProcessStamp } from "../controller-process-identity.js";
import { createDecisionWakeOriginAgent } from "../decision-wakeup.js";
import { SERVER_RESTART_RETRY_MAX_ATTEMPTS } from "../execution-recovery-attempt.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { createSystemRecovery } from "../system-recovery-state.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createHeartbeatRunState } from "./run-state.js";
import { issueService } from "../issues.js";
import { instanceSettingsService } from "../instance-settings.js";
import { requestTaskRetry } from "../task-retry.js";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "./retries.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const fixture = nativeRestartFixture();
  let db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, owner: string, commenter: string, grantId: string, calls: string;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let api: Awaited<ReturnType<typeof createApp>> | undefined;
  let refuseStageUpload: boolean;
  let stageError: string;
  let afterClaim: ((id: string) => Promise<void>) | undefined;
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
    refuseStageUpload = false;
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
    heartbeat = heartbeatService(db, { beforeRunAttempt: async id => afterClaim?.(id), nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const opened = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        const { revision, criteria } = execution.completionContract.contract;
        await writeFile(reply, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Checked.",
          completionClaim: { contractRevision: revision, objectiveSatisfied: true,
            criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          // Simulate the transport refusing the upload at the pre-launch boundary,
          // after the real selector staged the run and before the Runner starts.
          if (refuseStageUpload) throw new Error(stageError);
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

  async function occupySlot() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    return async () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, busy!.id)));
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
  async function interrupted(input: { actor: string; writer?: string; owed?: boolean; hold?: boolean; owned?: boolean; afterTurn?: string }) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Long conversation task", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, statusVersion: 4 });
    if (input.owned) await taskDirectory(issueId);
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: input.writer ?? owner, payload: { issueId, taskId: issueId } });
    await drain();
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

  realProcessIt.each(["Retry", "recorded", "later work", "changed checkpoint", "wrong successor", "reset", "not kept"])(
    "uses the failed writer's own published checkpoint only for its authorized successor: %s", async mode => {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    await taskDirectory(issueId);
    // Fail the first provider turn and its ordinary status retry. Both runs
    // publish through the real executor. Never seed or edit a session field.
    await writeFile(calls + ".fail", "interrupt");
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    await drain();
    await rename(calls + ".fail", calls + ".ended");
    const initial = await runs(issueId);
    expect(initial).toHaveLength(2);
    const source = initial.at(-1)!;
    expect(source.status).toBe("failed");
    const sessionId = source.nativeSessionId;
    expect(sessionId).toBeTruthy();
    const thread = `thread-${sessionId}`;
    expect(source.runnerProfileJson?.sessionCheckpoint).toMatchObject({ sessionId: thread,
      identity: { runId: source.id, companyId, agentId, sessionId, issueId } });
    const state = createHeartbeatRunState(db);
    const pointer = () => state.getTaskSession(companyId, agentId, "paperclip_runner", issueId);
    expect(await pointer()).toMatchObject({ lastRunId: source.id, sessionParamsJson: { sessionId } });
    const before = await opens();
    expect(before).toEqual([`thread/start:${thread}`, `thread/resume:${thread}`]);
    // The local peer cannot lose a remote controller. Project just that failure
    // classification and its watchdog action on the already failed writer.
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    await db.update(heartbeatRuns).set({ errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.id)));
    const release = await occupySlot();
    if (mode === "Retry") {
      const request = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "session", initiatedBy: "restart_recovery",
        observedRunId: source.id, idempotencyKey: `native-restart:${source.id}` });
      expect(request.accepted).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, request.requestId!);
    } else {
      const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
        fingerprint: `native-continuation:${source.id}`, nextAction: "Awaiting recovery", maxAttempts: 3,
        evidence: { runId: source.id, originalFailureCode: "native_session_interrupted" } }).returning();
      expect(await ensureFreshContinuation(db, { companyId, runId: source.id, trigger: "held_recovery" }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      if (mode === "not kept") await db.update(issueRecoveryActions).set({
        evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,session}'`,
      }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, action!.id)));
    }
    if (mode === "wrong successor") await db.update(issueRecoveryActions).set({
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{continuationRunId}', to_jsonb(gen_random_uuid()))`,
    }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    if (mode === "changed checkpoint") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', '42'::jsonb)`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source.id)));
    if (mode === "later work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: source.id,
      eventType: "turn.started", stream: "provider", level: "info", message: "Late provider work" });
    if (mode === "reset") await state.clearTaskSessions(companyId, agentId, { taskKey: issueId });
    await release();
    await drain();
    const completed = await runs(issueId);
    expect(completed).toHaveLength(3);
    const next = completed.at(-1)!;
    expect(next.status).toBe("succeeded");
    const turns = (await readFile(calls + ".turns", "utf8")).trim().split("\n");
    expect(turns).toHaveLength(3);
    if (mode === "Retry" || mode === "recorded") {
      expect.soft(next.nativeSessionId).toBe(sessionId);
      expect.soft((await opens()).slice(before.length)).toEqual([`thread/resume:${thread}`]);
      expect.soft(turns.slice(before.length)).toEqual([thread]);
      expect(await pointer()).toMatchObject({ lastRunId: next.id, sessionParamsJson: { sessionId } });
    } else {
      expect(next.nativeSessionId).not.toBe(sessionId);
      expect((await opens()).slice(before.length)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
    }
  }, 90_000);

  // The local backend has no remote lease recovery worker. Settle its
  // retryable coordinator and release the test lease as on the stopped box.
  async function settleLostUpload(issueId: string, runId: string) {
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, recoveryState: "blocked" })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null })
      .where(and(taskWhere(issueId), eq(issues.executionRunId, runId)));
  }

  async function lostUpload(actor: string, losses: number, taskOwned = false, withHistory = false) {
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
    refuseStageUpload = true;
    await open();
    refuseStageUpload = false;
    const history = await runs(issueId);
    expect(history).toHaveLength(2);
    const prior = history[0]!, lost = history[1]!;
    expect(prior.status).toBe("succeeded");
    expect(lost).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", error: stageError,
      nativeSessionId: prior.nativeSessionId, sessionIdAfter: null, runnerProfileJson: { sessionCheckpoint: {
        identity: { runId: lost.id, sessionId: prior.nativeSessionId }, cursor: null, terminal: null, activeTurnId: null } } });
    const pointer = await createHeartbeatRunState(db).getTaskSession(companyId, agentId, "paperclip_runner", issueId);
    expect(pointer).toMatchObject({ lastRunId: prior.id, sessionParamsJson: { sessionId: prior.nativeSessionId } });
    expect(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`]);
    await settleLostUpload(issueId, lost.id);
    let runId = lost.id;
    // Each additional failure is the previous loss's own recorded recovery.
    for (let n = 1; n < losses; n++) {
      const release = await occupySlot();
      expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      refuseStageUpload = true;
      await release();
      await drain();
      refuseStageUpload = false;
      const again = (await runs(issueId)).at(-1)!;
      expect(again).toMatchObject({ status: "failed", retryOfRunId: runId, errorCode: "native_session_interrupted",
        error: "Boat signed upload failed", nativeSessionId: prior.nativeSessionId, sessionIdAfter: null,
        runnerProfileJson: { sessionCheckpoint: { identity: { runId: again.id, sessionId: prior.nativeSessionId }, cursor: null } } });
      expect(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`]);
      await settleLostUpload(issueId, again.id);
      runId = again.id;
    }
    return { issueId, runId, prior, pointerId: pointer!.id, earlier: lost.id, open };
  }

  realProcessIt.each(["task", "detail"].flatMap(route => ["pinned", "pin missing", "receipt changed"].map(mode => ({ route, mode }))))(
    "a $route Retry interrupted at handover before selection: $mode", async ({ route, mode }) => {
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const retry = (await runs(issueId)).at(-1)!;
    expect(retry).toMatchObject({ status: "queued", nativeSessionId: null, contextSnapshot: { forceFreshSession: true } });
    // Lose the claim before any session selection. No working provider was started.
    const stamp = new Date();
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      nativePhase: "terminal_failure", startedAt: stamp, finishedAt: stamp,
      errorCode: "native_warm_owner_handover_timeout", error: "native_warm_owner_handover_timeout",
      ...(mode === "pin missing" ? { runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'personRetryCheckpoint'` } : {}),
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, retry.id)));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: stamp,
      ...(mode === "receipt changed" ? { requestedByActorId: commenter } : {}),
    }).where(wakeWhere(retry.wakeupRequestId!));
    await db.insert(nativeRunFinalizations).values({ runId: retry.id, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_warm_owner_handover_timeout", recoveryState: "blocked" });
    await settleLostUpload(issueId, retry.id);
    expect(await ensureFreshContinuation(db, { companyId, runId: retry.id, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await release();
    await drain();
    const history = await runs(issueId);
    expect(history).toHaveLength(4);
    const next = history.at(-1)!;
    expect(next.status).toBe("succeeded");
    const kept = mode === "pinned";
    expect.soft(next.nativeSessionId === prior.nativeSessionId).toBe(kept);
    expect((await opens()).slice(1)).toEqual([`${kept ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  // Fork: drive the two actual Retry routes and the held-work check. A
  // queued keep is not evidence of a resume. All cases check the wire.
  const restoreSteps = ["snapshot_lookup", "snapshot_download", "sandbox_restore"];
  const downloads = ["download", "download refused", "download deadline", "download other"];
  const common = ["upload", "lease", "settled", "messages", "accepted", "late work", "board", "identity stopped", ...downloads];
  const taskControls = ["identity unbound", "identity missing", "new conversation", "stop", "reset", "new writer", "changed account",
    "without copy", "handover", "two uploads", "double press", "earlier work", "restore unknown", "forced reset", "superseded",
    "identity remote", "lost Retry", "lease fresh", "legacy claim", "checkpoint refused", "reconciliation", "provider crash",
    "bad receipt", "changed source", "late copy", ...restoreSteps];
  const automatic = ["settled", ...downloads, "identity stopped", "two uploads", "earlier work", "late download work", "lease fresh",
    "forced reset", "lost Retry", ...restoreSteps];
  realProcessIt.each([...["task", "detail"].flatMap(route => [...common, ...(route === "task" ? taskControls : [])].map(cause => ({ route, cause }))),
    ...automatic.map(cause => ({ route: "held", cause }))])(
    "the $route continuation after $cause respects the current conversation", async ({ route, cause }) => {
    const author = cause === "messages" ? commenter : owner;
    if (downloads.includes(cause) || cause === "late download work") {
      const suffix = { "download refused": ": the transfer was refused", "download deadline": ": deadline reached",
        "download other": ": unknown" }[cause];
      stageError = `Boat signed download failed${suffix ?? ""}`;
    }
    if (cause.startsWith("identity")) stageError = "runner_remote_process_identity_unavailable";
    const f = await lostUpload(author, 1, true, cause === "messages");
    const { issueId, prior } = f;
    let runId = f.runId;
    const repeated = cause === "two uploads" || cause === "earlier work" || cause === "lost Retry";
    const browser = route !== "held" || cause === "lost Retry" ? await openBoard(author, true) : undefined;
    if (repeated) {
      refuseStageUpload = true;
      if (cause === "lost Retry") {
        const release = await occupySlot();
        await browser!.post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
        const queued = (await runs(issueId)).at(-1)!;
        expect(queued.contextSnapshot).toMatchObject({ forceFreshSession: true, wakeReason: "task_retry", previousRunId: runId });
        await release();
        await drain();
      } else await f.open();
      refuseStageUpload = false;
      const second = (await runs(issueId)).at(-1)!;
      expect(second.id).not.toBe(f.runId);
      if (cause === "lost Retry") {
        expect(second.contextSnapshot?.forceFreshSession).toBe(false);
        expect(second.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
      }
      expect(second).toMatchObject({ status: "failed", error: "Boat signed upload failed", nativeSessionId: prior.nativeSessionId,
        runnerProfileJson: { sessionCheckpoint: { identity: { runId: second.id } } } });
      await settleLostUpload(issueId, second.id);
      runId = second.id;
      if (cause === "earlier work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId, eventType: "turn.started",
        stream: "provider", level: "info", message: "An earlier turn started" });
    }
    const source = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const turn = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: "turn.accepted",
      stream: "provider", level: "info", message: "The provider accepted a turn" });
    if (cause === "accepted") await turn();
    if (cause === "forced reset" || cause === "lease fresh") await db.update(heartbeatRuns).set({
      contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"forceFreshSession":true}'::jsonb`,
    }).where(source);
    if (cause === "superseded") await db.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('freshContinuationSupersededAt', clock_timestamp())`,
    }).where(source);
    const restore = restoreSteps.includes(cause) || cause === "restore unknown";
    if (restore) {
      const step = cause === "restore unknown" ? "after_turn" : cause;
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
      expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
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
    // A previous-version worker must retain its stock fresh policy.
    if (route !== "held") expect(carrier.contextSnapshot?.forceFreshSession).toBe(true);
    expect(carrier.status).toBe("queued");
    const keep = ["upload", "lease", "handover", "settled", "messages", "without copy", "board", "two uploads", "double press",
      "download", "download refused", "download deadline", "lost Retry", ...restoreSteps].includes(cause)
      || (cause === "identity stopped" && route !== "task");
    if (cause === "late work" || cause === "late download work") await turn();
    if (cause === "legacy claim") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'personRetryCheckpoint'` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, carrier.id)));
    if (cause === "bad receipt") await db.update(agentWakeupRequests).set({ requestedByActorId: commenter })
      .where(wakeWhere(carrier.wakeupRequestId!));
    if (cause === "changed source") await db.update(heartbeatRuns).set({ errorCode: "native_checkpoint_resume_refused" }).where(source);
    if (cause === "late copy") await db.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', '42'::jsonb)`,
    }).where(source);
    if (cause === "reset") await createHeartbeatRunState(db).clearTaskSessions(companyId, agentId, { taskKey: issueId });
    if (cause === "new writer") {
      const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", invocationSource: "automation" }).returning();
      await db.update(agentTaskSessions).set({ lastRunId: other!.id })
        .where(and(eq(agentTaskSessions.id, f.pointerId), eq(agentTaskSessions.companyId, companyId)));
    }
    if (cause === "changed account") await db.update(agentTaskSessions).set({
      sessionParamsJson: sql`${agentTaskSessions.sessionParamsJson} || jsonb_build_object('paperclipAiCredentialIdentity', gen_random_uuid())`,
    }).where(and(eq(agentTaskSessions.id, f.pointerId), eq(agentTaskSessions.companyId, companyId)));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: prior.nativeSessionId!,
      currentRunId: carrier.id, beforeCreatedAt: carrier.createdAt });
    // With a non-local stopped lease but only a local directory, the task
    // Retry still needs workspace isolation. No session rule can bypass it.
    if (cause === "identity stopped" && route === "task") {
      expect(carrier.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
    }
    if (cause === "identity remote") {
      // The local test Runner cannot execute a remote-only directory. Prove
      // this separate admission shape without bypassing environment selection.
      expect(selected?.id).toBe(prior.id);
      expect(carrier.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
      await release();
      return;
    }
    if (keep) expect.soft(selected?.id).toBe(prior.id);
    await release();
    await drain();
    const all = await runs(issueId);
    expect(all).toHaveLength(repeated ? 4 : 3);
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
    expect(next).toMatchObject({ id: carrier.id, status: "succeeded", responsibleUserId: author,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${author}:`) } } });
    if (!keep) {
      expect(next.nativeSessionId).not.toBe(prior.nativeSessionId);
      expect((await opens()).slice(1)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
      return;
    }
    expect.soft(next.nativeSessionId).toBe(prior.nativeSessionId);
    expect.soft(await opens()).toEqual([`thread/start:thread-${prior.nativeSessionId}`, `thread/resume:thread-${prior.nativeSessionId}`]);
    expect((await readFile(calls + ".turns", "utf8")).trim().split("\n")).toEqual([
      `thread-${prior.nativeSessionId}`, `thread-${prior.nativeSessionId}`,
    ]);
  }, 60_000);

  realProcessIt.each(["recorded", "waiting comment", "later Send", "foreign events", "provider started", "superseded writer", "late work",
    "writer changed", "late settlement", "controller checkpoint", "provider event", "reset", "pointer B",
    "no copy on another session", "unrelated pointer", "wrong session", "repeat recorded", "repeat waiting comment", "repeat with work",
    "four upload losses"])(
    "passes a refused Runner-stage upload only to the last committed writer: %s", async mode => {
    const waiting = mode.endsWith("waiting comment") || mode === "later Send";
    const actor = waiting ? commenter : owner;
    const lost = await lostUpload(actor, mode === "four upload losses" ? 4 : mode.startsWith("repeat") ? 2 : 1);
    const previous = lost.prior;
    const f = { ...lost, commentId: randomUUID() };
    if (mode === "pointer B" || mode === "unrelated pointer") {
      const writer = mode === "unrelated pointer" ? (await db.insert(heartbeatRuns).values({ companyId, agentId,
        status: "succeeded", invocationSource: "automation" }).returning())[0]!.id : f.runId;
      await db.update(agentTaskSessions).set({ lastRunId: writer })
        .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.id, lost.pointerId)));
    }
    // With no inherited copy the failed attempt has its own native id. It is
    // outside the previous session's search even without a recovery decision.
    if (mode === "no copy on another session") {
      const other = randomUUID();
      await db.update(heartbeatRuns).set({ nativeSessionId: other,
        runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson} - 'sessionCheckpoint',
          '{nativeExecutionInput,session,normalizedSessionId}', to_jsonb(${other}::text))`,
      }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    }
    const providerStarted = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId, eventType: "turn.started",
      stream: "provider", level: "info", message: "Provider work" });
    if (mode === "provider started") await providerStarted();
    if (mode === "foreign events") {
      const foreign = randomUUID();
      await db.insert(companies).values({ id: foreign, name: "Separate company", issuePrefix: `OT${foreign.slice(0, 8).toUpperCase()}` });
      // The event foreign keys are independent. A mismatched event may not
      // supply evidence for this run or give the other company a checkpoint.
      await db.insert(heartbeatRunEvents).values(["session.started", "turn.started", "item.completed"].map((eventType, index) => ({
        companyId: foreign, agentId, runId: f.runId, eventType, seq: 1_000_000 + index, stream: "provider",
        payload: { prpEvent: { turnId: "other-turn" } },
      })));
      expect(await findNativeSessionResumeRun(db, { companyId: foreign, agentId, issueId: f.issueId,
        normalizedSessionId: previous.nativeSessionId!, beforeCreatedAt: new Date() })).toBeNull();
    }
    if (waiting) {
      await db.insert(issueComments).values({ id: f.commentId, companyId, issueId: f.issueId, authorType: "user", authorUserId: actor,
        body: "The latest person input on this task." });
      await park(f);
    }
    const release = await occupySlot();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: waiting ? "saved_input" : "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    if (waiting) await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier.status).toBe("queued");
    if (mode !== "provider started") expect(carrier.contextSnapshot?.forceFreshSession).not.toBe(true);
    if (mode === "later Send") {
      const browser = await openBoard(commenter);
      const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: "A separate later instruction." }).expect(201);
      await waitForCondition("later Send after the saved carrier", async () =>
        (await taskWakes(f.issueId)).some(w => w.payload?.commentId === sent.body.id));
    }
    if (mode === "late work") await providerStarted();
    if (mode === "repeat with work") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: lost.earlier,
      eventType: "turn.started", stream: "provider", level: "info", message: "Work on the intervening run" });
    if (mode === "controller checkpoint") await db.insert(nativeRunnerCheckpoints).values({ companyId, issueId: f.issueId,
      runId: f.runId, part: "header", material: { sessionId: previous.nativeSessionId } });
    if (mode === "provider event") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId,
      eventType: "session.resumed", stream: "provider", level: "info", message: "Provider session was opened" });
    if (mode === "wrong session") await db.update(agentTaskSessions).set({
      sessionParamsJson: sql`${agentTaskSessions.sessionParamsJson} || jsonb_build_object('sessionId', gen_random_uuid())`,
    }).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.id, lost.pointerId)));
    if (mode === "writer changed") await appendHeartbeatRunEvent(db, { companyId, agentId, runId: previous.id, eventType: "turn.started",
      stream: "provider", level: "info", message: "The earlier writer ran another turn" });
    if (mode === "late settlement") await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || '{"executionRecovery":{"providerWorkStarted":true}}'::jsonb`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    if (mode === "reset") await createHeartbeatRunState(db).clearTaskSessions(companyId, agentId, { taskKey: f.issueId });
    if (mode === "superseded writer") await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('freshContinuationSupersededAt', clock_timestamp())`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, previous.id)));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId: f.issueId, normalizedSessionId: previous.nativeSessionId!,
      currentRunId: carrier.id, beforeCreatedAt: carrier.createdAt });
    const keep = ["waiting comment", "recorded", "foreign events", "pointer B", "no copy on another session", "repeat recorded", "repeat waiting comment",
      "four upload losses"].includes(mode);
    expect.soft(selected?.id).toBe(keep ? previous.id : f.runId);
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    if (waiting) {
      if (keep) expect(next.contextSnapshot?.wakeCommentIds).toEqual([f.commentId]);
      const received = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position('The latest person input' in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(received).toEqual([{ run: carrier.id }]);
    }
    if (!keep) {
      expect(next.nativeSessionId).not.toBe(previous.nativeSessionId);
      return;
    }
    expect.soft(next).toMatchObject({ id: carrier.id, status: "succeeded", nativeSessionId: previous.nativeSessionId, responsibleUserId: actor });
    expect((await readFile(calls + ".turns", "utf8")).trim().split("\n")).toEqual([
      `thread-${previous.nativeSessionId}`, `thread-${previous.nativeSessionId}`,
    ]);
    expect(await opens()).toEqual([`thread/start:thread-${previous.nativeSessionId}`, `thread/resume:thread-${previous.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["system", "person"])(
    "a handover keep still resumes when a late message waits for %s delivery", async path => {
    const f = await interrupted({ actor: commenter, writer: commenter, hold: true });
    await db.update(heartbeatRuns).set({ errorCode: "native_warm_owner_handover_timeout", error: "native_warm_owner_handover_timeout" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    await db.update(nativeRunFinalizations).set({ failureCode: "native_warm_owner_handover_timeout" })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, f.runId)));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await park(f);
    const release = await occupySlot();
    if (path === "system") {
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    } else {
      const later = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: commenter,
        body: "A separate instruction after settlement." }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: commenter, payload: { issueId: f.issueId, commentId: later[0]!.id },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: later[0]!.id, source: "issue.comment" } });
    }
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    expect(carrier.contextSnapshot?.wakeCommentIds).toContain(f.commentId);
    expect(carrier.contextSnapshot?.wakeReason).toBe(path === "system" ? "issue_recovery_action_restored" : "issue_commented");
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    expect(await runs(f.issueId)).toHaveLength(3);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["same account", "different account"])(
    "a signed-in Send parked between settlement and delivery starts fresh once: %s", async account => {
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: commenter, permissionKey: "agents:create" });
    const sender = await openBoard(commenter);
    const paused = await sender.post(`/api/agents/${agentId}/pause`).send({});
    expect(paused.status, paused.body.error).toBe(200);
    const text = "Check the amber ledger once.";
    const comment = await sender.post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201);
    await waitForCondition("the second person's wake is parked", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.commentId === comment.body.id && w.status === "deferred_issue_execution"));
    const same = account === "same account";
    let expectedGrant = grantId;
    if (!same) {
      const next = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
        name: "Different account", apiKey: "fixture-other", agentIds: [], allAgents: true }, `other-${agentId}`);
      expectedGrant = next.grantId;
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 },
        aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...next } } })
        .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    }
    const release = await occupySlot();
    const resumed = await sender.post(`/api/agents/${agentId}/resume`).send({});
    expect(resumed.status, resumed.body.error).toBe(200);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const all = await runs(f.issueId);
    const next = all.at(-1)!;
    const deliveries = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(all).toHaveLength(3);
    expect(deliveries).toEqual([{ run: next.id }]);
    // The recorded system wake still acts for the interrupted person, not
    // the message's author. It cannot take that person's old conversation.
    expect(comment.body.authorUserId).toBe(commenter);
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: owner,
      contextSnapshot: { forceFreshSession: true, aiConnection: { sessionIdentity: expect.stringContaining(`${expectedGrant}:${owner}:`) } } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect((await opens()).slice(1)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["Retry", "recorded", "upload", "upload Retry", "earlier upload", "lease Retry"])(
    "respects the interrupted run's fresh request: %s", async mode => {
    const automatic = mode.endsWith("Retry");
    const f = mode === "earlier upload" ? await lostUpload(owner, 2)
      : { ...await interrupted({ actor: owner, hold: !automatic, owned: automatic }), earlier: null };
    // The request survives in context even if preparation stops before it
    // assigns a native session. A different run still owns the old pointer.
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"forceFreshSession":true}'::jsonb`,
      ...(mode.startsWith("upload") ? { error: "Boat signed upload failed" } : {}),
      ...(mode === "lease Retry" ? { errorCode: "controller_lease_lost", error: "controller lease lost" } : {}),
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.earlier ?? f.runId)));
    if (automatic) {
      const receipt = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: owner,
        actorSource: "session", initiatedBy: "restart_recovery", observedRunId: f.runId, idempotencyKey: `native-restart:${f.runId}` });
      expect(receipt.accepted).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
    } else {
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    }
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("succeeded");
    expect.soft(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/start:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each([["Retry", "owner"], ["recorded", "owner"], ["Retry", "commenter"], ["recorded", "commenter"]])(
    "a restart without waiting input keeps the original writer's thread: %s, %s", async (mode, writer) => {
    const actor = writer === "owner" ? owner : commenter;
    const f = await interrupted({ actor, writer: actor, hold: mode === "recorded", owned: mode === "Retry" });
    if (mode === "recorded") await record(f);
    else await retry(f.runId, actor);
    await drain();
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    const next = all.at(-1)!;
    expect.soft(next.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(next).toMatchObject({ status: "succeeded", responsibleUserId: actor, nativeSessionId: f.prior.nativeSessionId,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${actor}:`) } } });
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["native_session_interrupted", "native_continuation_requires_reconciliation"])(
    "a failed turn's own empty seal permits a kept conversation at isolated recovery admission: %s", async errorCode => {
    const f = await interrupted({ actor: owner, hold: true, afterTurn: errorCode });
    // Model a turn whose checkpoint was published before the remote Runner
    // disappeared. A fresh workspace is necessary; there is no parked message.
    const previous = f.prior.runnerProfileJson!.sessionCheckpoint as { identity: Record<string, unknown> };
    await db.update(heartbeatRuns).set({ nativeSessionId: f.prior.nativeSessionId, driverKind: f.prior.driverKind,
      runnerProfileJson: { nativeWorkspaceFinalizationOwner: "cleanup-pending",
        sessionCheckpoint: { ...previous, identity: { ...previous.identity, runId: f.runId } } },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned",
        firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId: f.runId, commentIds: [],
          wakeupRequestIds: [], claimedAt: new Date().toISOString() } } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    const [saved] = await db.update(agentTaskSessions).set({ lastRunId: f.runId }).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, f.issueId))).returning();
    expect(saved!.sessionParamsJson?.sessionId).toBe(f.prior.nativeSessionId);
    await occupySlot();
    await record(f);
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("queued");
    expect(next.contextSnapshot?.freshContinuationIsolation).toBeTruthy();
    expect(next.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(saved!.sessionDisplayId).toBeTruthy();
    expect(next.sessionIdBefore).toBe(saved!.sessionDisplayId);
  }, 60_000);

  realProcessIt("a parked instruction keeps its own account and stock freshness at recovery", async () => {
    const f = await interrupted({ actor: owner, hold: true });
    await park(f);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter,
      contextSnapshot: { wakeCommentIds: [f.commentId], forceFreshSession: true,
        aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
  }, 60_000);

  realProcessIt("an automatic Retry still starts fresh when the task has no reusable workspace", async () => {
    const f = await interrupted({ actor: owner });
    await retry(f.runId, owner);
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect((await opens()).at(-1)).toBe(`thread/start:thread-${next.nativeSessionId}`);
  }, 60_000);

  realProcessIt.each(["parked", "parked after request", "incompatible", "person Retry"])("keeps the original fresh policy: %s", async mode => {
    const f = await interrupted({ actor: commenter, writer: commenter });
    if (mode === "parked") await park(f);
    if (mode === "incompatible") await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    const request = mode === "person Retry" ? await requestTaskRetry({ db, companyId, issueId: f.issueId, observedRunId: f.runId,
      actorId: commenter, actorSource: "session", idempotencyKey: randomUUID() }) : await requestInterruptedNativeTurnRetry(db, f.runId);
    const id = (request as { requestId: string }).requestId;
    expect(id).toBeTruthy();
    if (mode === "parked after request") await park(f);
    const release = await occupySlot();
    await heartbeat.resumeTaskRetry(companyId, id);
    await release();
    await drain();
    const next = (await runs(f.issueId)).find(r => r.contextSnapshot?.taskRetryRequestId === id)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { forceFreshSession: true } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
  }, 60_000);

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

  realProcessIt("an automatic Retry stays with the interrupted commenter when that person sends after claim", async () => {
    const f = await interrupted({ actor: commenter });
    const release = await occupySlot();
    const id = await retry(f.runId, commenter);
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", contextSnapshot: { taskRetryRequestId: id } });
    const browser = await openBoard(commenter);
    await release();
    await sendAfterClaim(f.issueId, carrier.id, commenter, browser);
  }, 60_000);

  realProcessIt("Resume with no session IDs seals the person's post-claim Send once", async () => {
    const issueId = randomUUID(), lost = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "New task", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: owner, createdByUserId: owner });
    const controllerStarted = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({ id: lost, companyId, agentId, issueId, runtimeMode: "legacy", status: "running",
      invocationSource: "assignment", triggerDetail: "system", responsibleUserId: owner, executionStage: "preparing",
      controllerBootId: randomUUID(), controllerProcess: { ...currentControllerProcessStamp(), processStartedAt: controllerStarted.toISOString() },
      controllerLeaseExpiresAt: sql`clock_timestamp() - interval '1 millisecond'`, startedAt: new Date(),
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      contextSnapshot: { issueId, taskId: issueId, executionRetryAccounting: { version: 1,
        failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS, maxTurnContinuations: 0,
        serverRestarts: SERVER_RESTART_RETRY_MAX_ATTEMPTS, serverRestartWindowStartedAt: new Date().toISOString() } } });
    await db.update(issues).set({ executionRunId: lost, status: "blocked" }).where(taskWhere(issueId));
    await heartbeat.reapOrphanedRuns();
    expect((await runs(issueId)).find(r => r.id === lost)).toMatchObject({ status: "failed", errorCode: "process_lost",
      sessionIdBefore: null, sessionIdAfter: null, nativeSessionId: null });
    const release = await occupySlot();
    const browser = await openBoard(owner);
    const selected = await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "resume_process_lost_run", payload: { issueId, taskId: issueId, resumeFromRunId: lost } }).expect(202);
    const carrier = (await runs(issueId)).at(-1)!;
    expect(carrier).toMatchObject({ id: selected.body.id, status: "queued" });
    expect(carrier.contextSnapshot?.resumeFromRunId).toBeUndefined();
    await release();
    await sendAfterClaim(issueId, carrier.id, owner, browser);
  }, 60_000);

  realProcessIt.each(["Send", "second interruption"])("a recorded restart owes the commenter's input: %s", async mode => {
    const f = await interrupted({ actor: commenter, owed: true, hold: true });
    expect((await taskWakes(f.issueId)).filter(w => w.status === "deferred_issue_execution")).toEqual([]);
    const release = await occupySlot();
    await record(f);
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", responsibleUserId: commenter, retryOfRunId: f.runId,
      contextSnapshot: { wakeCommentIds: [f.commentId] } });
    if (mode === "Send") {
      const browser = await openBoard(commenter);
      await release();
      await sendAfterClaim(f.issueId, carrier.id, commenter, browser);
      return;
    }
    // The real system receipt is bound to the comment. Interrupt this attempt
    // before its first provider turn, then use the ordinary restart hook again.
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: f.issueId,
      startedAt: new Date(), finishedAt: new Date(), errorCode: "native_session_interrupted", nativePhase: "terminal_failure",
      error: "runner_remote_process_identity_unavailable" }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, carrier.id)));
    await db.insert(heartbeatRunEvents).values(exitEvent(carrier.id, carrier.nextEventSeq));
    await db.update(agentWakeupRequests).set({ status: "finished", finishedAt: new Date() }).where(wakeWhere(carrier.wakeupRequestId!));
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(taskWhere(f.issueId));
    const id = await retry(carrier.id, commenter);
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { taskRetryRequestId: id,
      aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } });
  }, 60_000);
});
