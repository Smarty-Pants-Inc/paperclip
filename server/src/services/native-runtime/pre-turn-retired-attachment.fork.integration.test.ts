// Fork: read the durable state of a previous controller that never signed in,
// then refused the retry's journal because the box belonged to the prior writer.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, readdir, rename, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { WebSocketServer } from "ws";
import { and, eq, isNull, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agentTaskSessions, agentWakeupRequests, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { next, type Task } from "../../__tests__/helpers/pre-turn-retry-fixture.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { buildNativeHarnessBackupManifestStreamed, migrateRunnerdStateRootForExecution, nativeSessionFailureSourceCode,
  providerSessionIdentityFromDurableProviderState, scopedRunnerdStateRoot, verifyNativeHarnessBackupStreamed } from "./native-session-executor.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { insertMigratedNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_RUNNER_RETIREMENT_SCHEMA } from "./native-runner-retirement.js";
import { rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { preTurnFailure } from "./pre-turn-session.js";
import { pinKeptRestart } from "./kept-restart-source.fork.js";
import { retrySessionDecision } from "./retry-keeps-session.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { issueService } from "../issues.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema, verifyIssueMonitorWake } from "../issue-monitors.js";

async function startScheduledCheck({ db, companyId, issueId, agentId, heartbeat }: Task) {
  const now = new Date(), due = new Date(now.getTime() + 60_000);
  const nextCheckAt = due.toISOString();
  const { monitor } = setTaskMonitorSchema.parse({ idempotencyKey: "check-ledger",
    monitor: { nextCheckAt, notes: "Check the ledger." } });
  await db.transaction(async tx => {
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const [issue] = await tx.select().from(issues).where(task).for("update");
    const patch = prepareIssueMonitorUpdate(issue!, monitor, { type: "agent", agentId }, now);
    await tx.update(issues).set(patch).where(task);
  });
  // The scheduler scans all tasks. Match this booking to the run that lost its transport.
  expect((await heartbeat.tickIssueMonitors(due)).triggered).toBeGreaterThan(0);
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.idempotencyKey, `issue-monitor:${issueId}:${nextCheckAt}`)));
  expect(wake).toMatchObject({ reason: "issue_monitor_due", requestedByActorId: "heartbeat_scheduler" });
  return wake!.runId;
}

// Save the actual completed Runner and the external test peer's durable thread.
// The only copy the next launch can use is the one published by the writer.
async function saveConversation(t: Task) {
  const { first, companyId, issueId, db } = t;
  const execution = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
  const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id));
  const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId: first.id, bootId: finalization!.controllerBootId! });
  const root = join(t.root, first.nativeSessionId!);
  const backupRoot = join(t.root, "saved");
  await rename(root, backupRoot);
  await rename(join(t.root, "provider.json"), join(backupRoot, "provider.json"));
  const providerState = JSON.parse(await readFile(join(backupRoot, "runner", "codex-provider-state.json"), "utf8"));
  const providerSessionIdentity = providerSessionIdentityFromDurableProviderState({ execution, providerState });
  const manifest = await buildNativeHarnessBackupManifestStreamed({ execution, runnerInstanceId: first.runnerInstanceId!,
    sourceProviderLeaseId: randomUUID(), backupRoot, providerSessionIdentity });
  await writeFile(join(backupRoot, "manifest.json"), JSON.stringify(manifest));
  const storage = createStorageService(createLocalDiskStorageProvider(join(t.root, "objects")));
  const scopeDigest = basename(scopedRunnerdStateRoot(execution));
  await persistNativeHarnessBackup({ db, owner, storage, root: backupRoot, scopeDigest });
  return async () => {
    const destination = join(t.root, "restored");
    expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot: destination })).toBe(true);
    const current = join(destination, "current");
    expect(await verifyNativeHarnessBackupStreamed({ root, execution, runnerInstanceId: first.runnerInstanceId! }, [current])).not.toBeNull();
    await rename(current, root);
    await rename(join(root, "provider.json"), join(t.root, "provider.json"));
  };
}

async function refuseFollower(t: Task, message: boolean, missingMarker: boolean) {
  const { first, companyId, agentId, issueId, db } = t;
  const runId = randomUUID(), runnerInstanceId = first.runnerInstanceId!, sessionId = first.nativeSessionId!;
  const previous = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
  const execution = { ...previous, binding: { ...previous.binding, runId } };
  const sessionCheckpoint = rebindNativeSessionCheckpoint({ previousRun: first, currentExecution: execution, toolRefreshOnResume: true });
  expect(sessionCheckpoint?.providerSessionId).toBe(t.checkpoint.providerSessionId);
  const [comment] = message ? await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: t.owner,
    body: "Check the violet ledger" }).returning() : [];
  const code = "native_continuation_requires_reconciliation";
  const originalFailureCode = missingMarker ? "native_session_interrupted" : "runner_ingress_startup_failed";
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
    status: "failed", driverKind: first.driverKind, runnerInstanceId, nativeSessionId: sessionId, sessionIdBefore: first.sessionIdAfter,
    contextSnapshot: { issueId, taskId: issueId, ...(comment ? { wakeCommentId: comment.id, wakeCommentIds: [comment.id],
      source: "issue.comment", wakeReason: "issue_commented" } : {}) }, responsibleUserId: t.owner,
    errorCode: code, invocationSource: "assignment", nativePhase: "terminal_failure", finishedAt: new Date(),
    runnerProfileJson: { nativeToolContractFingerprint: first.runnerProfileJson!.nativeToolContractFingerprint,
      nativeExecutionInput: execution, inheritedProcessIdentityRunId: first.id, sessionCheckpoint } });
  const binding = { runId, companyId, issueId };
  const event = { companyId, runId, agentId, stream: "system", level: "info" } as const;
  await appendHeartbeatRunEvent(db, { ...event, eventType: PROCESS_START_REQUESTED });
  await appendHeartbeatRunEvent(db, { ...event, eventType: PROCESS_IDENTITY_RECORDED });
  if (missingMarker) await appendHeartbeatRunEvent(db, { ...event, eventType: "native.remote_runner_recovery_failed",
    payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "marker_missing" } } });
  await appendHeartbeatRunEvent(db, { ...event, eventType: "native.recovery.transition",
    payload: { runnerDisposition: "reattach_remote_runner", controllerGeneration: 2 } });
  const root = scopedRunnerdStateRoot(execution);
  const core = new DurablePrpControlPlane({ stateDirectory: join(t.root, "attempt"), expectedRunnerVersion: "0.3.0",
    expectedRunnerDigest: `sha256:${createHash("sha256").update("fixture").digest("hex")}`,
    identity: { runnerInstanceId, normalizedSessionId: sessionId, runId, environmentLeaseId: execution.binding.executionWorkspaceId!,
      turnId: `turn-${runId}`, itemId: `item-${runId}` } });
  const socket = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(socket, "listening");
  const address = socket.address();
  if (!address || typeof address === "string") throw new Error("missing address");
  const endpoint = { kind: "ssh_loopback_websocket" as const, websocketUrl: `ws://127.0.0.1:${address.port}/`,
    secretHeaders: [] as [], generation: "test", refresh: async () => endpoint, close: async () => {} };
  let saved: DurablePrpCheckpoint | undefined;
  try {
    core.setCheckpointPersistence(async value => { saved = value; });
    const template = { provider: execution.provider, authorizedTools: {} };
    core.persistRunAttachTemplate(template);
    core.queueCommand("run.attach", template);
    const handle = connectRunnerPrpIngress({ authority: core, endpoint, startupDeadlineMs: 100 });
    const refusal = await handle.ready.then(() => null, (e: Error) => e).finally(() => handle.close());
    expect(nativeSessionFailureSourceCode(refusal)).toBe("runner_ingress_startup_failed");
    core.queueCommand("runner.drain");
    core.queueCommand("runner.suspend");
    await core.flushCheckpoint();
    expect(core.store.state.connectionCount).toBe(0);
    expect(core.store.state.commands.map(c => c.status)).toEqual(["pending", "pending", "pending"]);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, binding, saved!));
  } finally {
    for (const client of socket.clients) client.terminate();
    socket.close();
    await core.stop();
  }
  const controllerBootId = randomUUID(), leaseOwner = `${controllerBootId}:1:${randomUUID()}`, nonce = randomUUID();
  const controller = { controllerBootId, controllerGeneration: 1, leaseOwner };
  await db.insert(nativeRunFinalizations).values({ ...binding, phase: "terminal_failure", failureCode: code,
    attempt: 2, controllerGeneration: 2, recoveryState: "blocked", failureDetail: { originalFailureCode,
      ...(missingMarker ? { remoteRunnerRecovery: { stage: "process_verification", reason: "marker_missing" } } : {}),
      recoveryMode: "exact_checkpoint_resume", recoverable: true, replacementDenied: "fresh_continuation",
      providerEventsExist: false, providerSessionEstablished: true, checkpointExists: true },
    runnerRetirement: { ...controller, schema: NATIVE_RUNNER_RETIREMENT_SCHEMA, disposition: "retire", commandId: randomUUID(),
      runnerInstanceId, retiredAt: new Date().toISOString(), incarnation: { nonce, pid: 5150, processStartFingerprint: null,
        markerPath: join(root, "runner-process.identity") }, stoppedAt: new Date().toISOString(), stoppedBy: controller,
      stopEvidence: { kind: "process_exit", nonce, pid: 5150, observed: "not_running" } } });
  const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
  const lease = { id: randomUUID(), companyId, heartbeatRunId: runId, provider: "sandbox", providerLeaseId: randomUUID() };
  await db.insert(environmentLeases).values({ ...lease, issueId, environmentId: environment!.id, status: "expired",
    releasedAt: new Date(), cleanupStatus: "success", metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease,
      { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
  // Real controller projection, no Runner journal: the retired process is gone.
  await mkdir(root, { recursive: true, mode: 0o700 });
  expect(await restoreNativeRunnerCheckpoint(db, binding, root, sessionId)).toBeTruthy();
  const failure = await migrateRunnerdStateRootForExecution({ db, execution, allowLocalRecovery: false, allowVerifiedBackup: true,
    restartRecovery: { kind: "resume_dead_runner", runId, leaseOwner, restartKind: "hard", providerAttempt: 2,
      recoveryRequestId: null, controllerGeneration: 2 } }).then(() => null, (e: Error) => e);
  expect(failure?.message).toBe("runner_state_identity_mismatch: authority_indeterminate");
  expect((await readdir(join(dirname(root), "quarantine"))).some(name => name.startsWith(`${basename(root)}.identity_indeterminate.`))).toBe(true);
  await db.update(heartbeatRuns).set({ error: failure!.message }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
    cause: code, ownerType: "system", returnOwnerAgentId: agentId, fingerprint: runId, nextAction: "Waiting for recovery",
    evidence: { runId, originalFailureCode } });
  return runId;
}

describeEmbeddedPostgres("a retired attachment with no provider turn", () => {
  const open = piConversationFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex")); });
  afterEach(() => { vi.unstubAllEnvs(); });
  realProcessIt("keeps the person's changed queue order for two unread requests", async () => {
    const t = await open(undefined, true);
    const { companyId, issueId, agentId, owner } = t;
    const [a, b] = await t.db.insert(issueComments).values(["April", "June"].map((month, i) => ({
      companyId, issueId, authorType: "user" as const, authorUserId: owner, body: `Check ${month}.`,
      createdAt: new Date(Date.now() - 1000 + i),
    }))).returning();
    // The board moved the second message ahead of the first. The queue
    // delivers both, in that order; neither was part of an earlier turn.
    const wakeCommentIds = [b!.id, a!.id];
    await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: a!.id, mutation: "comment", wakeCommentIds },
      // The fresh opening carries request labels; a resumed turn can use a short delta without them.
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: a!.id, wakeCommentIds, forceFreshSession: true,
        source: "issue.comment", wakeReason: "issue_commented" } });
    expect((await t.drain()).at(-1)?.status).toBe("succeeded");
    const last = (await readFile(join(t.root, "request-order"), "utf8")).trim().split("\n").at(-1)!;
    expect(JSON.parse(last)).toEqual([`Earlier request from the user, message ${b!.id}:`,
      `Latest request from the user, message ${a!.id}:`]);
  }, 90_000);
  realProcessIt("a person's /new still clears the writer if the first opening then fails", async () => {
    const t = await open("chat", true);
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const pointer = () => t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    expect((await pointer())[0]?.lastRunId).toBe(t.first.id);
    const send = async (body: string) => {
      await issueService(t.db).addComment(t.issueId, body, { userId: t.owner }, { clientRequestId: randomUUID() });
      await deliverConversationComments(t.db, await task(), t.heartbeat.wakeup);
      return (await t.drain()).at(-1)!;
    };
    expect((await send("/new")).resultJson?.conversationReset).toBe(true);
    expect(await pointer()).toHaveLength(0);
    t.edits.beforeDispatch = async () => {
      delete t.edits.beforeDispatch;
      t.edits.holdClaim = true;
      await readFile(join(t.root, "missing-workspace-input"));
    };
    await send("Check April.");
    expect((await t.runs())[2]).toMatchObject({ status: "failed", resultJson: { executionRecovery: { providerWorkStarted: false } } });
    expect(await pointer()).toHaveLength(0);
    delete t.edits.holdClaim;
    await t.drain();
    expect(await t.opens()).not.toContain(t.resume);
  }, 90_000);

  realProcessIt.each(["silent box during a scheduled check", "live file", "previous save", "edited message", "unpublished replacement", "published replacement",
    "no receipt", "one of two receipts", "cleanup failed", "missing receipt with comment", "missing receipt with Retry"])("a lost transport: %s", async shape => {
    const t = await open(undefined, true);
    const restore = shape === "previous save" ? await saveConversation(t) : null;
    await restore?.();
    const { companyId, agentId, db, issueId, owner } = t;
    // The agent's own scheduled check opened the turn: no message waits, and the box stopped answering in the middle of it.
    const scheduled = shape.startsWith("silent box");
    const [comment] = scheduled ? [] : await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "Check the violet ledger" }).returning();
    await writeFile(t.mode, "accepted-then-failed");
    // A local turn failure also schedules a status repair. On this disposable database
    // queue a lock behind its INSERT but ahead of dispatch's UPDATE. Polling for a
    // committed row would race the dispatch and could start the local-only retry.
    const code = shape.endsWith("replacement") ? "native_restart_recovery_blocked" : "native_provider_terminal_failed";
    let classified: Promise<void> | undefined;
    t.edits.afterResume = async () => {
      delete t.edits.afterResume;
      let locked!: () => void;
      const ready = new Promise<void>(resolve => { locked = resolve; });
      classified = db.transaction(async tx => {
        const [wake] = await tx.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
          comment ? sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}` : eq(agentWakeupRequests.reason, "issue_monitor_due")));
        const runId = wake!.runId!;
        expect(runId).toBeTruthy();
        if (scheduled) {
          // Verify the wake while the task is active. The failure below moves it to blocked.
          const [run] = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot, wakeupRequestId: heartbeatRuns.wakeupRequestId })
            .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
          expect(run!.wakeupRequestId).toBe(wake!.id);
          expect.soft(await verifyIssueMonitorWake(tx, { companyId, issueId, agentId, ...run! })).toBe(true);
        }
        await tx.execute(sql`lock table agent_wakeup_requests in share mode`);
        locked();
        const waiting = async (mode: string) => (await tx.execute(sql`select 1 from pg_locks
          where relation = 'agent_wakeup_requests'::regclass and not granted and mode = ${mode}
          and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length > 0;
        await waitForCondition("local status retry inserting", () => waiting("RowExclusiveLock"));
        const skip = db.transaction(async owner => {
          await owner.execute(sql`lock table agent_wakeup_requests in share row exclusive mode`);
          const repair = await owner.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date() })
            .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
              eq(agentWakeupRequests.reason, "issue_status_changed"), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
              eq(agentWakeupRequests.status, "queued"), isNull(agentWakeupRequests.runId),
              sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusRetry,sourceRunId}' = ${runId}`))
            .returning({ id: agentWakeupRequests.id });
          expect(repair).toHaveLength(1);
        });
        await waitForCondition("hold before dispatch", () => waiting("ShareRowExclusiveLock"));
        return { skip };
      }).then(({ skip }) => skip);
      await Promise.race([ready, classified]);
    };
    const requestedId = comment ? (await t.heartbeat.wakeup(agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" },
    }))!.id : await startScheduledCheck(t);
    const turns = await t.drain();
    await classified;
    const lost = turns.at(-1)!;
    expect(lost.id).toBe(requestedId);
    expect(lost).toMatchObject({ status: "failed", nativeSessionId: t.first.nativeSessionId,
      resultJson: { firstTurnDispatchCommitted: true } });
    await db.transaction(async tx => {
      await tx.update(heartbeatRuns).set({ errorCode: code, error: "Notification transport failed closed: runner_process_termination_unconfirmed"
        + (scheduled ? ": runnerd process supervision failed: runner_remote_process_identity_unavailable" : "") })
        .where(eq(heartbeatRuns.id, lost.id));
      await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: code, recoveryState: "blocked",
        resultId: null, assessmentId: null, decisionId: null,
        failureDetail: { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume",
          providerSessionEstablished: true, providerEventsExist: true, recoverable: false, recoveryOwner: { kind: "board" } } })
        .where(eq(nativeRunFinalizations.runId, lost.id));
    });
    const events = await db.select({ kind: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, lost.id)));
    expect(events.map(event => event.kind)).toContain("turn.accepted");
    const deliveries = async () => (await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n");
    expect(await deliveries()).toEqual(["0", scheduled ? "0" : "1"]);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    const [environment] = await db.insert(environments).values({ name: `sandbox-${lost.id}`, driver: "sandbox" }).returning();
    // Project the remote lease in place of the local transport's one lease.
    // Until its own termination receipt arrives, no new writer may start.
    const [lease] = await db.update(environmentLeases).set({ provider: "sandbox", providerLeaseId: randomUUID(),
      environmentId: environment!.id, status: scheduled ? "released" : "expired", releasedAt: new Date(), cleanupStatus: "success" })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, lost.id))).returning();
    const source = { ...lost, errorCode: code };
    if (shape.endsWith("replacement")) {
      await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!,
        { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id));
      const hold = (await t.holds()).find(h => h.status === "active");
      const action = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
        cause: code, ownerType: "system", returnOwnerAgentId: agentId, fingerprint: lost.id, nextAction: "Waiting for recovery",
        evidence: { runId: lost.id } };
      if (hold) await db.update(issueRecoveryActions).set(action).where(eq(issueRecoveryActions.id, hold.id));
      else await db.insert(issueRecoveryActions).values(action);
      const pointer = async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId)))[0]!;
      const before = await pointer();
      expect(before.lastRunId).toBe(lost.id);
      await writeFile(t.mode, "ok");
      if (shape === "published replacement") {
        const replacement = (await next(t, lost.id, "system")).at(-1)!;
        expect(replacement).toMatchObject({ status: "succeeded", contextSnapshot: { source: "execution.reconciled", forceFreshSession: true } });
        expect(replacement.nativeSessionId).not.toBe(lost.nativeSessionId);
        expect(await pointer()).toMatchObject({ lastRunId: replacement.id, sessionParamsJson: { sessionId: replacement.nativeSessionId } });
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
        return;
      }
      t.edits.beforeDispatch = async () => {
        delete t.edits.beforeDispatch;
        t.edits.holdClaim = true;
        await readFile(join(t.root, "missing-workspace-input"));
      };
      const [, , attempted] = await next(t, lost.id, "system");
      expect(attempted).toMatchObject({ status: "failed", contextSnapshot: { source: "execution.reconciled", forceFreshSession: true },
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
      expect(await pointer()).toEqual(before);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      // Retaining the pointer does not authorize a blocked restart.
      delete t.edits.holdClaim;
      await t.drain();
      return;
    }
    const readPin = () => pinKeptRestart(db, source, source.runnerProfileJson?.sessionCheckpoint, false);
    expect(await readPin()).toBeUndefined();
    if (shape.includes("receipt") || shape === "cleanup failed") {
      if (shape === "one of two receipts") {
        await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!,
          { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id));
        await db.insert(environmentLeases).values({ companyId, heartbeatRunId: lost.id, issueId, environmentId: environment!.id,
          provider: "sandbox", providerLeaseId: randomUUID(), status: "active" });
      } else if (shape === "cleanup failed") {
        await db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed" }).where(eq(environmentLeases.id, lease!.id));
      }
      const active = (await t.holds()).find(h => h.status === "active");
      const hold = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", cause: code,
        ownerType: "board", returnOwnerAgentId: agentId, fingerprint: lost.id, nextAction: "Waiting for recovery",
        evidence: { runId: lost.id, originalFailureCode: "notification_transport_failed" } };
      if (active) await db.update(issueRecoveryActions).set(hold).where(eq(issueRecoveryActions.id, active.id));
      else await db.insert(issueRecoveryActions).values(hold);
      await writeFile(t.mode, "ok");
      if (shape.endsWith("comment") || shape.endsWith("Retry")) await next(t, lost.id, shape.endsWith("Retry") ? "task Retry" : "comment");
      const { settleUnrecoverableExecutions, deliverReconciledExecutions } = await import("../execution-recovery-resolution.js");
      const sweep = async (now: Date) => {
        const { reconcileSafeNativeReplacements } = await import("./native-safe-replacement.js");
        const { verifyStoppedNativeSessionForAutomaticReplacement } = await import("./native-session-executor.js");
        await reconcileSafeNativeReplacements(db, now, { verifyStoppedSession: run => verifyStoppedNativeSessionForAutomaticReplacement(db, run) });
        await settleUnrecoverableExecutions(db, now);
        await t.heartbeat.reconcileStrandedAssignedIssues();
        await t.heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
        await deliverReconciledExecutions(db, t.heartbeat.wakeup);
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId });
        return t.drain();
      };
      expect(await sweep(new Date(lost.finishedAt!.getTime() + 60_000))).toHaveLength(2);
      expect(await readPin()).toBeUndefined();
      // An outstanding lease has a separate ownership deadline read with PostgreSQL's clock.
      const deadline = new Date(lost.finishedAt!.getTime() + 10 * 60_000);
      if (shape === "one of two receipts") {
        await db.update(heartbeatRuns).set({ finishedAt: sql`now() - interval '10 minutes'` }).where(eq(heartbeatRuns.id, lost.id));
      }
      const after = await sweep(shape === "one of two receipts" ? new Date() : deadline);
      expect(after).toHaveLength(3);
      expect(after[2]).toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
      expect(after[2]!.nativeSessionId).not.toBe(t.first.nativeSessionId);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
      expect((await readFile(join(t.root, "cut-off-note"), "utf8")).trim().split("\n")).toEqual(["0", "0", "1"]);
      if (shape === "missing receipt with comment") {
        const [newer] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
          eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorUserId, owner),
          eq(issueComments.body, "Please finish checking April.")));
        const last = (await readFile(join(t.root, "request-order"), "utf8")).trim().split("\n").at(-1)!;
        expect(JSON.parse(last)).toEqual([`Earlier request from the user, message ${comment!.id}:`,
          `Latest request from the user, message ${newer!.id}:`]);
      }
      expect(await readPin()).toBeUndefined();
      return;
    }
    await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!,
      { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, lease!.id));
    if (!(await t.holds()).length) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "active", cause: code, ownerType: "board", returnOwnerAgentId: agentId,
      fingerprint: lost.id, nextAction: "Waiting for recovery", evidence: { runId: lost.id, originalFailureCode: "notification_transport_failed" } });
    const [fin] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, lost.id));
    expect(fin).toMatchObject({ phase: "terminal_failure", resultId: null, leaseOwner: null, failureCode: code });
    expect(await retrySessionDecision(db, { companyId, agentId, issueId, adapterType: "paperclip_runner", sourceRunId: lost.id })).toBe(true);
    expect(await readPin()).toMatchObject({ acceptedTransport: true });
    if (restore) {
      // Take the entire earlier generation, including its Runner journal.
      // Replacing only the provider file would reuse a settled turn id.
      await rename(join(t.root, t.first.nativeSessionId!), join(t.root, "cut-off"));
      await rename(join(t.root, "provider.json"), join(t.root, "cut-off", "provider.json"));
      await restore();
    } else if (shape === "edited message") {
      await db.update(issueComments).set({ body: "Check the orange ledger", updatedAt: new Date() }).where(eq(issueComments.id, comment!.id));
    }
    await writeFile(t.mode, "ok");
    const continued = (await next(t, lost.id, "system")).at(-1)!;
    expect.soft(continued.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect.soft(continued.status, continued.error ?? "continued").toBe("succeeded");
    // The same thread id does not prove which turn its file includes. Carry
    // the current revision once in the restart, with the interruption notice.
    expect.soft(await deliveries()).toEqual(scheduled ? ["0", "0", "0"] : ["0", "1", shape === "edited message" ? "0" : "1"]);
    expect((await readFile(join(t.root, "edited"), "utf8")).trim().split("\n")).toEqual(["0", "0", shape === "edited message" ? "1" : "0"]);
    expect((await readFile(join(t.root, "cut-turn"), "utf8")).trim().split("\n")).toEqual(["0", "0", "1"]);
  }, 90_000);

  realProcessIt.each(["one second late", "never"])("waits for the failed start's stop receipt: %s", async arrival => {
    const task = await open(undefined, true);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(task.root, "controller"));
    const restore = await saveConversation(task);
    const runId = await refuseFollower(task, true, true);
    await restore();
    const { db, companyId, issueId } = task;
    const { ensureFreshContinuation, FRESH_CONTINUATION_PENDING_BOUND_MS } = await import("../fresh-continuation-fallback.js");
    const { settleUnrecoverableExecutions, deliverReconciledExecutions } = await import("../execution-recovery-resolution.js");
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId));
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` })
      .where(eq(environmentLeases.id, lease!.id));
    const source = (await task.runs()).find(run => run.id === runId)!;
    const ended = source.finishedAt!.getTime(), deadline = ended + FRESH_CONTINUATION_PENDING_BOUND_MS;
    const hold = async () => (await task.holds()).find(h => h.evidence.runId === runId)!;
    const decide = (at: number) => ensureFreshContinuation(db, { companyId, runId, trigger: "recovery_refused", now: new Date(at) });

    // Drive the disposition clock, not a sleep: the first check must commit before the receipt can exist.
    const start = ended + 60_000;
    await settleUnrecoverableExecutions(db, new Date(start));
    const { evidence } = await hold();
    expect(evidence.freshContinuationCheck).toMatchObject({ kind: "exact_recovery_pending", reason: "pre_turn_release_pending" });
    expect(evidence.freshContinuation).toBeUndefined();
    expect(await preTurnFailure(db, { companyId, issueId, runId })).toBeNull();
    expect(await decide(start + 999)).toMatchObject({ kind: "exact_recovery_pending", reason: "pre_turn_release_pending" });
    const waiting = await task.runs();
    expect(waiting).toHaveLength(2);
    expect(waiting[1]?.resultJson?.freshContinuationSupersededAt).toBeUndefined();
    if (arrival === "one second late") {
      const arrived = new Date(start + 1_000);
      await db.update(environmentLeases).set({ releasedAt: arrived,
        metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(lease!.metadata)}::jsonb` }).where(eq(environmentLeases.id, lease!.id));
      const { nextCheckAt } = evidence.freshContinuationCheck as { nextCheckAt: number };
      expect(nextCheckAt).toBeGreaterThanOrEqual(arrived.getTime());
      expect(nextCheckAt).toBeLessThanOrEqual(start + 15_000);
      await settleUnrecoverableExecutions(db, new Date(nextCheckAt));
      expect((await hold()).evidence.freshContinuation).toMatchObject({ session: "kept", preTurnWriter: { lastRunId: task.first.id } });
      await deliverReconciledExecutions(db, task.heartbeat.wakeup);
      const runs = await task.drain();
      expect(runs).toHaveLength(3);
      expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: task.first.nativeSessionId });
      expect(await task.opens()).toEqual(["thread/start:-", task.resume]);
      expect((await readFile(join(task.root, "deliveries"), "utf8")).trim().split("\n")).toEqual(["0", "1"]);
    } else {
      expect(await decide(deadline - 1)).toMatchObject({ kind: "exact_recovery_pending", retryAt: new Date(deadline) });
      expect(await decide(deadline)).toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
      expect((await hold()).evidence.freshContinuation).not.toHaveProperty("session");
      expect(await decide(deadline + 1)).toMatchObject({ kind: "already_continued" });
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, issueId), sql`${issueComments.presentation}->>'kind' = 'system_notice'`));
      expect(notices.filter(n => n.body.includes("couldn't confirm that the previous computer stopped"))).toHaveLength(1);
    }
  }, 90_000);

  realProcessIt.each(["other person", "late work"] as const)("a published quarantine follower cannot pass over %s", async change => {
    const task = await open(undefined, true);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(task.root, "controller"));
    const restore = await saveConversation(task);
    const failed = await refuseFollower(task, true, true);
    await restore();
    const { db, companyId, issueId, agentId } = task;
    await db.update(agentTaskSessions).set({ lastRunId: failed }).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    task.edits.holdClaim = true;
    const [, , queued] = await next(task, failed, "system");
    expect(queued?.status).toBe("queued");
    expect(queued?.contextSnapshot?.preTurnRetrySession).toMatchObject({ lastRunId: failed, failedStartId: failed });
    if (change === "other person") {
      await issueService(db).addComment(issueId, "Check the orange ledger.", { userId: randomUUID() }, { authorType: "user" });
    } else {
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId: failed, eventType: "turn.accepted",
        stream: "provider", level: "info", message: "A late receipt contradicts the quarantine." });
    }
    task.edits.holdClaim = false;
    const [, , continued] = await task.drain();
    if (change === "other person") {
      expect(continued?.status).toBe("succeeded");
      expect(continued?.nativeSessionId).not.toBe(task.first.nativeSessionId);
      expect(await task.opens()).toEqual(["thread/start:-", "thread/start:-"]);
      // Somebody else wrote the note, so it waits for a turn on its author's own access and this start opens without it.
      expect((await readFile(join(task.root, "edited"), "utf8")).trim().split("\n").map(n => Number(n) > 0)).toEqual([false, false]);
    } else {
      expect(continued).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(await task.opens()).toEqual(["thread/start:-"]);
    }
  }, 90_000);

  realProcessIt.each([[false, false], [true, false], [true, true]] as const)("continues from the saved writer after quarantine, with a message: %s, marker missing: %s", async (message, missingMarker) => {
    const task = await open(undefined, true);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(task.root, "controller"));
    const restore = await saveConversation(task);
    const failed = await refuseFollower(task, message, missingMarker);
    await restore();
    const { db, companyId, issueId, agentId } = task;
    const source = { companyId, issueId, agentId, runId: failed };
    for (const contrary of ["still running", "another incarnation", "unconfirmed lease", "turn started", "different writer"]) {
      const rollback = new Error("read-only control");
      await expect(db.transaction(async tx => {
        if (contrary === "still running" || contrary === "another incarnation") {
          await tx.update(nativeRunFinalizations).set({ runnerRetirement: contrary === "still running"
            ? sql`${nativeRunFinalizations.runnerRetirement} - 'stoppedAt'`
            : sql`jsonb_set(${nativeRunFinalizations.runnerRetirement}, '{stopEvidence,nonce}', '"different"'::jsonb)`
          }).where(eq(nativeRunFinalizations.runId, failed));
        } else if (contrary === "unconfirmed lease") {
          await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` })
            .where(eq(environmentLeases.heartbeatRunId, failed));
        } else if (contrary === "turn started") {
          await tx.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, failed));
        } else {
          await tx.update(agentTaskSessions).set({ sessionParamsJson: { sessionId: randomUUID() } }).where(eq(agentTaskSessions.taskKey, issueId));
        }
        expect(await preTurnFailure(tx, source), contrary).toBeNull();
        throw rollback;
      })).rejects.toBe(rollback);
    }
    // A previous controller could write the failed follower's ID without a
    // new provider session. Its exact, separate parent must still be verified.
    if (missingMarker) await db.update(agentTaskSessions).set({ lastRunId: failed }).where(eq(agentTaskSessions.taskKey, issueId));
    const [, , continued] = await next(task, failed, "system");
    expect.soft(await task.opens()).toEqual(["thread/start:-", task.resume]);
    expect.soft(continued?.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(continued?.sessionIdBefore).toBe(task.first.sessionIdAfter);
    expect.soft(continued?.sessionIdAfter).toBe(task.first.sessionIdAfter);
    expect.soft(continued?.nativeSessionId).toBe(task.first.nativeSessionId);
    expect.soft(continued?.status, continued?.error ?? "continued").toBe("succeeded");
    expect((await readFile(join(task.root, "deliveries"), "utf8")).trim().split("\n")).toEqual(["0", message ? "1" : "0"]);
  }, 90_000);
});
