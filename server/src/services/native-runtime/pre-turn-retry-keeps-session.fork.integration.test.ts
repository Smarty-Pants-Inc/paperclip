import { spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { WebSocketServer } from "ws";
import express from "express";
import request from "supertest";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { detachNativeSessionsForRestart, nativeSessionFailureSourceCode, REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT } from "./native-session-executor.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { assertPreTurnRetrySession } from "./pre-turn-session.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { rebindNativeSessionCheckpoint } from "./native-session-resume.js";
import { describeEmbeddedPostgres, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { ensureFreshContinuation, nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { writeDeferredExecutionWait } from "../deferred-execution-wait.js";
import { requestTaskRetry } from "../task-retry.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { issueService } from "../issues.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";
import { verifiedTurnSignalSequence } from "./native-tool-receipt-limit.js";
import { NATIVE_TOOL_CALL_LIMIT_NOTICE } from "./native-tool-call-limit.js";
import { runRemoteProviderVerification } from "./remote-provider-pack.js";

type Task = Awaited<ReturnType<ReturnType<typeof piConversationFixture>>>;

// A live holder with an unsettled outbox. Run both inventory and process probes on the test's own child.
async function refuseRetirement(t: Task, runId: string) {
  const runnerId = t.first.runnerInstanceId!;
  const root = join(t.root, "sandbox");
  const marker = join(root, "sessions", "prior", "runner");
  await mkdir(marker, { recursive: true });
  const child = spawn(process.execPath, ["-e", "process.stdin.resume()", "--", "--runner-id", runnerId]);
  const exit = once(child, "exit");
  try {
    await once(child, "spawn");
    await writeFile(join(marker, "runner-process.identity"), `${randomUUID()}\n${child.pid}\n${new Date().toISOString()}\n${runnerId}\n`);
    await writeFile(join(marker, "runner-state.json"), JSON.stringify({ runId: t.first.id, runnerInstanceId: runnerId,
      outbox: [{}], pendingTerminalDelivery: null }));
    await retireSandboxRunnerPortHolders({ db: t.db, companyId: t.companyId, agentId: t.agentId, runId, runtimeRoot: root,
      ownSessionRoot: join(root, "sessions", "next"), providerLeaseId: randomUUID(), retireInProcess: async () => false,
      runner: { execute: async request => {
        const result = spawnSync(request.command, request.args ?? [], { cwd: root, encoding: "utf8", timeout: request.timeoutMs });
        return { exitCode: result.status, timedOut: !!result.error, stdout: result.stdout, stderr: result.stderr,
          signal: result.signal, pid: result.pid, startedAt: new Date().toISOString() };
      } } });
  } finally {
    child.stdin.end();
    await exit;
  }
}

// The earlier controller still owns the journal when ingress to the follow-up fails.
// Use the real checkpoint codec, authentication deadline and the previous turn's actual Pi snapshot.
async function neverAttached(t: Task, activeRunId?: string) {
  const { first, companyId, agentId, issueId, db } = t;
  const id = activeRunId ?? randomUUID();
  const previous = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
  const execution = { ...previous, binding: { ...previous.binding, runId: id,
    executionWorkspaceId: previous.binding.executionWorkspaceId === first.id ? id : previous.binding.executionWorkspaceId } };
  const sessionCheckpoint = rebindNativeSessionCheckpoint({ previousRun: first, currentExecution: execution, toolRefreshOnResume: true });
  expect(sessionCheckpoint?.providerSessionId).toBe(t.checkpoint.providerSessionId);
  const identity = { runId: first.id, runnerInstanceId: first.runnerInstanceId!, normalizedSessionId: first.nativeSessionId!,
    environmentLeaseId: previous.binding.executionWorkspaceId!, turnId: `turn-${first.id}`, itemId: `item-${first.id}` };
  const core = new DurablePrpControlPlane({ stateDirectory: join(t.root, "handover"), expectedRunnerVersion: "0.3.0",
    expectedRunnerDigest: `sha256:${createHash("sha256").update("test").digest("hex")}`, identity });
  const socket = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(socket, "listening");
  const address = socket.address();
  if (typeof address !== "object" || !address) throw new Error("missing ingress address");
  const endpoint = { kind: "ssh_loopback_websocket" as const, websocketUrl: `ws://127.0.0.1:${address.port}/`,
    secretHeaders: [] as [], generation: "test", refresh: async () => endpoint, close: async () => {} };
  let saved: DurablePrpCheckpoint | undefined;
  try {
    core.setCheckpointPersistence(async value => { saved = value; });
    core.stageRunAttachment({ ...identity, runId: id, turnId: `turn-${id}`, itemId: `item-${id}` }, { provider: execution.provider });
    await core.flushCheckpoint();
    const handle = connectRunnerPrpIngress({ authority: core, endpoint, startupDeadlineMs: 100 });
    const failure = await handle.ready.then(() => null, (error: Error) => error).finally(() => handle.close());
    expect(failure?.message).toContain("runner_ingress_auth_failed");
    const code = nativeSessionFailureSourceCode(failure);
    expect(code).toBe("runner_ingress_startup_failed");
    expect(saved?.predecessor?.runId).toBe(first.id);
    // A live startup writes its own failure receipt. The historical case below
    // predates that receipt and depends on the staged attachment instead.
    if (activeRunId) throw failure;
    // Restore a terminal failed run at the recovery boundary, not a second provider turn.
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "failed", driverKind: first.driverKind, runnerInstanceId: first.runnerInstanceId, nativeSessionId: first.nativeSessionId,
      sessionIdBefore: first.sessionIdAfter, contextSnapshot: { issueId, taskId: issueId }, responsibleUserId: t.owner,
      errorCode: code, error: failure!.message, invocationSource: "assignment", nativePhase: "terminal_failure", finishedAt: new Date(),
      runnerProfileJson: { nativeToolContractFingerprint: first.runnerProfileJson!.nativeToolContractFingerprint,
        nativeExecutionInput: execution, inheritedProcessIdentityRunId: first.id, sessionCheckpoint } });
    await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "terminal_failure", failureCode: code,
      recoveryState: "blocked", failureDetail: { recoveryMode: "ambiguous_state", providerEventsExist: false,
        providerSessionEstablished: true, checkpointExists: true } });
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: id }, saved!));
    const [environment] = await db.insert(environments).values({ name: `sandbox-${id}`, driver: "sandbox" }).returning();
    const lease = { id: randomUUID(), companyId, heartbeatRunId: id, provider: "sandbox", providerLeaseId: randomUUID() };
    await db.insert(environmentLeases).values({ ...lease, issueId, environmentId: environment!.id, status: "released",
      releasedAt: new Date(), cleanupStatus: "success", metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease,
        { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", cause: "native_continuation_requires_reconciliation", ownerType: "system", returnOwnerAgentId: agentId,
      fingerprint: id, nextAction: "Waiting for recovery", evidence: { runId: id, originalFailureCode: code } });
    return id;
  } finally {
    for (const client of socket.clients) client.terminate();
    socket.close();
    await core.stop();
  }
}

async function remoteWriter(t: Task, runId: string) {
  const workspaceId = randomUUID();
  const location = { environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: randomUUID(), remoteCwd: t.root };
  await t.db.insert(executionWorkspaces).values({ id: workspaceId, companyId: t.companyId, sourceIssueId: t.issueId,
    mode: "isolated", strategyType: "remote", name: "Previous sandbox", providerType: "remote", providerRef: t.root,
    metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null,
      source: { kind: "empty" }, location, writerRunId: runId, dirty: true } } });
  const remoteWorkspace = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: location.leaseId,
    providerLeaseId: location.providerLeaseId, remoteCwd: t.root, epoch: 1, state: "prepared", snapshotId: null };
  await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ remoteWorkspace })}::jsonb` })
    .where(eq(heartbeatRuns.id, runId));
}

async function next(t: Task, failedId: string, carrier: string) {
  const { db, heartbeat, companyId, agentId, owner, issueId } = t;
  if (carrier === "system") {
    const decision = await ensureFreshContinuation(db, { companyId, runId: failedId, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  } else if (carrier === "run Retry") {
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: failedId, requestedByActorType: "user", requestedByActorId: owner,
      payload: { issueId, taskId: issueId }, contextSnapshot: { actorId: owner, responsibleUserId: owner, triggeredBy: "board" } });
  } else if (carrier === "task Retry") {
    const retry = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "local_implicit",
      observedRunId: failedId, idempotencyKey: randomUUID() });
    expect(retry.accepted, JSON.stringify(retry)).toBe(true);
    await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
  } else {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "Please finish checking April." }).returning();
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment",
        wakeReason: "issue_commented", ...(carrier === "/new" ? { forceFreshSession: true } : {}) } });
  }
  return t.drain();
}

describeEmbeddedPostgres("a failed start never spent a turn of the saved conversation", () => {
  const open = piConversationFixture();
  // Use the same disposable key from the opening turn through the last checkpoint read.
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex")); });
  afterEach(() => { vi.unstubAllEnvs(); });
  realProcessIt("the next chat message resumes the saved conversation after an ingress timeout", async () => {
    const t = await open("chat");
    const id = await neverAttached(t);
    const runs = await next(t, id, "comment");
    const continued = runs[2];
    expect(continued?.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: id });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(continued!.status, continued!.error ?? "continued").toBe("succeeded");
    expect(continued!.nativeSessionId).toBe(t.first.nativeSessionId);
  }, 60_000);
  realProcessIt.each(["startup receipt", "staged journal", "changed workspace"])("system recovery after ingress timed out: %s", async proof => {
    const t = await open(proof === "startup receipt" ? "chat" : undefined, proof !== "startup receipt");
    let id: string;
    if (proof !== "staged journal") {
      t.edits.beforeResume = async execution => {
        delete t.edits.beforeResume;
        if (proof === "startup receipt") await remoteWriter(t, execution.binding.runId);
        await neverAttached(t, execution.binding.runId);
      };
      const [, failed] = await t.wake();
      id = failed!.id;
      const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id));
      expect(owner).toMatchObject({ failureDetail: { originalFailureCode: "runner_ingress_startup_failed", beforeFirstTurn: true } });
    } else id = await neverAttached(t);
    const [, , resumed] = await next(t, id, "system");
    expect(resumed?.contextSnapshot?.wakeReason).toBe("issue_recovery_action_restored");
    expect(resumed?.contextSnapshot?.forceFreshSession).not.toBe(true);
    if (proof === "changed workspace") {
      const saved = parseNativeExecutionInput(t.first.runnerProfileJson!.nativeExecutionInput);
      const selected = parseNativeExecutionInput(resumed!.runnerProfileJson!.nativeExecutionInput);
      expect(selected.binding.executionWorkspaceId).not.toBe(saved.binding.executionWorkspaceId);
      expect(resumed?.errorCode).toBe("native_checkpoint_resume_refused");
      expect(await t.opens()).toEqual(["thread/start:-"]);
      return;
    }
    expect(resumed?.status, resumed?.error ?? "reconciled turn").toBe("succeeded");
    expect(resumed?.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);

  realProcessIt("the restarted controller can resume the receiver's own in-flight checkpoint", async () => {
    const t = await open("chat");
    const { db, companyId, issueId, agentId, heartbeat } = t;
    const source = await neverAttached(t);
    await writeFile(t.mode, "hold");
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: t.owner,
      body: "Finish the check." }).returning();
    const receiver = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    const runId = receiver!.id;
    try {
      await heartbeat.resumeQueuedRuns();
      await waitForCondition("live session checkpoint", async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        return (run!.runnerProfileJson?.sessionCheckpoint as { activeTurnId?: string })?.activeTurnId != null;
      }, 20_000);
      expect(await detachNativeSessionsForRestart([runId])).toMatchObject({ detachedRunIds: [runId] });
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run?.contextSnapshot?.previousRunId).toBe(source);
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(owner?.resultId).toBeNull();
      const binding = { companyId, issueId, agentId, runId, sessionId: run!.nativeSessionId!, sourceInstanceId: run!.runnerInstanceId!,
        controlPlaneSourceInstanceId: `${run!.runnerInstanceId}:control`, completionContractId: run!.completionContractId!,
        completionContractSha256: run!.completionContractSha256! };
      const restarted = new PaperclipControlPlanePort(db, binding);
      const checkpoint = await restarted.loadSessionCheckpoint();
      expect(checkpoint?.activeTurnId).toBeTruthy();
      expect(checkpoint?.sessionId).toBe(t.checkpoint.sessionId);
      await assertPreTurnRetrySession(db, binding, run?.contextSnapshot?.preTurnRetrySession, checkpoint);
      expect(checkpoint?.providerRecoveryPolicy).toBe("same_session_only");
      const backend = await t.driver(parseNativeExecutionInput(run!.runnerProfileJson!.nativeExecutionInput));
      const recovered = await backend.recoverSession!(checkpoint!, { signal: AbortSignal.timeout(15_000) });
      expect(recovered.recovered, recovered.reason).toBe(true);
      expect((await recovered.session!.snapshot()).activeTurnId).toBe(checkpoint!.activeTurnId);
      await recovered.session!.detachControllerForRestart!();
      // Reattachment can find the provider still live or reopen it. Neither
      // path may start another thread, change the thread or repeat the turn.
      expect([["thread/start:-", t.resume], ["thread/start:-", t.resume, t.resume]]).toContainEqual(await t.opens());
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    } finally {
      for (const bundle of t.transports.splice(0)) await stopOwnedProcessGroup(bundle.evidence().runnerPid, t.root);
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  async function saveCommentBeforeRelease(t: Task, id: string, remote = true) {
    const { db, companyId, issueId, agentId, owner, heartbeat } = t;
    if (remote) await remoteWriter(t, id);
    // The message arrives while the earlier run still owns execution. Release
    // then leaves its receipt for the normal stranded-queue promotion pass.
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, id));
    await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "Please check April too." }).returning();
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: comment!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: owner,
      contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id,
        source: "issue.comment", wakeReason: "issue_commented" } });
    const [waiting] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(waiting?.agentId).toBe(agentId);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    return waiting!;
  }

  realProcessIt.each(["resume", "reset", "replaced before promotion"])("a promoted saved comment is bound to the receiver: %s", async mode => {
    const t = await open("chat");
    const { db, issueId, companyId, agentId, heartbeat } = t;
    const id = await neverAttached(t);
    const waiting = await saveCommentBeforeRelease(t, id);
    const decision = await ensureFreshContinuation(db, { companyId, runId: id, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "saved_input" });
    if (mode === "replaced before promotion") {
      const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
      await db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    }
    if (mode === "reset") t.edits.afterResume = async () => {
      delete t.edits.afterResume;
      expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    };
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const [, , receiver] = await t.drain();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting!.id));
    expect(wake).toMatchObject({ reason: "issue_execution_promoted", runId: receiver?.id });
    expect(receiver?.retryOfRunId).toBeNull();
    expect.soft(receiver?.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: receiver!.id, lastRunId: t.first.id });
    expect.soft(await readFile(t.turns, "utf8")).toBe(mode === "resume" ? "turn\nturn\n" : "turn\n");
    expect(await t.opens()).toEqual(mode === "replaced before promotion" ? ["thread/start:-"] : ["thread/start:-", t.resume]);
    if (mode !== "resume") expect(receiver?.errorCode).toBe("native_checkpoint_resume_refused");
    else expect(receiver?.status).toBe("succeeded");
  }, 60_000);

  realProcessIt.each([
    ["resume", "release"], ["reset", "release"], ["replaced", "release"],
    ["resume", "resolved wait"], ["reset", "resolved wait"], ["replaced", "resolved wait"],
    ["resume", "pinned wait"], ["reset", "pinned wait"], ["replaced", "pinned wait"],
    ["resume", "newer send"], ["reset", "newer send"], ["replaced", "newer send"],
    ["replaced", "callback lost"], ["replaced", "callback lost on wait"], ["replaced", "other actor"],
    ["replaced", "callback lost on legacy wait"], ["replaced", "callback lost then withdrawn"],
    ["replaced", "callback lost then discarded"], ["replaced", "reset command"],
    ["replaced", "task Retry"], ["resume", "task Retry"], ["replaced", "handed-back task Retry"],
    ["replaced", "task message"], ["resume", "task message"], ["replaced", "task reassigned"], ["replaced", "task unowned"],
    ["replaced", "HTTP owner"], ["replaced", "HTTP reassigned"],
  ] as const)("upgrade with a saved comment from the previous writer: %s via %s", async (mode, carrier) => {
    const resolvedWait = carrier.endsWith("wait");
    const http = carrier.startsWith("HTTP");
    const ordinary = http || ["task message", "task reassigned", "task unowned"].includes(carrier);
    const t = await open(ordinary ? undefined : "chat", carrier.endsWith("task Retry") || ordinary);
    const { db, issueId, companyId, agentId, heartbeat } = t;
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed?.resultJson?.failureCause).toBe("native_predecessor_retirement_unproven");
    const waiting = await saveCommentBeforeRelease(t, failed!.id, !carrier.endsWith("task Retry"));
    const decision = await ensureFreshContinuation(db, { companyId, runId: failed!.id, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "saved_input" });
    if (decision.kind !== "continued") return;
    const [old] = carrier === "pinned wait"
      ? await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId))
      : await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,preTurnWriter}'` })
        .where(eq(issueRecoveryActions.id, decision.recoveryActionId)).returning();
    expect(old!.evidence).toMatchObject({ freshContinuation: { session: "kept", delivery: "saved_input" }, continuationDelivery: "not_requested" });
    if (resolvedWait) await writeDeferredExecutionWait(db, { companyId, requestId: waiting.id }, {
      reason: "execution_recovery", recoveryActionId: old!.id, message: "Waiting for the earlier run." });
    const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    if (mode !== "resume") expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
    if (mode === "replaced") await db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    if (ordinary) {
      const send = async (person: string, body: string) => {
        const comment = await issueService(db).addComment(issueId, body, { userId: person });
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: person, payload: { issueId, commentId: comment.id, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
        return t.drain();
      };
      const post = async (person: string, body: string, reason: string) => {
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId] };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(t.root, "http-storage")))));
        app.use(errorHandler);
        const response = await request(app).post(`/api/issues/${issueId}/comments`).send({ body, clientRequestId: randomUUID() });
        expect(response.status, response.body.error).toBe(201);
        await waitForCondition("comment route committed its deferred receipt", async () => {
          const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${response.body.id}`));
          if (!receipt) return false;
          expect(receipt).toMatchObject({ reason, requestedByActorId: person });
          return true;
        });
        return t.drain();
      };
      const sent = await send(t.owner, "Check May too.");
      const [original] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
      if (mode === "resume") {
        expect(sent.at(-1)?.status).toBe("succeeded");
        expect(sent.at(-1)?.nativeSessionId).toBe(t.first.nativeSessionId);
        expect(sent.at(-1)?.contextSnapshot?.preTurnRetrySession).toMatchObject({ id: pointer!.id, receivingRunId: sent.at(-1)!.id });
        expect(original?.runId).toBe(sent.at(-1)?.id);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect.soft(await t.opens()).toEqual(["thread/start:-"]);
        expect(original).toMatchObject({ status: "deferred_issue_execution", runId: null });
        expect(sent).toHaveLength(2);
        const [held] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
        expect(held?.outcome).toBe("blocked");
        expect(held?.nextAction).toMatch(/responsible/i);
        let person = t.owner;
        if (carrier !== "task message" && carrier !== "HTTP owner") {
          person = randomUUID();
          await db.insert(authUsers).values({ id: person, name: "Next", email: `${person}@example.test`,
            createdAt: new Date(), updatedAt: new Date() });
          await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person,
            membershipRole: "operator", status: "active" });
          await db.update(issues).set({ responsibleUserId: carrier === "task unowned" ? null : person }).where(eq(issues.id, issueId));
          expect(await (http ? post(t.owner, "From the previous person.", "issue_reopened_via_comment") :
            send(t.owner, "From the previous person."))).toHaveLength(2);
          expect(await t.opens()).toEqual(["thread/start:-"]);
          if (carrier === "task unowned") return;
        }
        const released = http ? await post(person, "Continue on a new thread.",
          carrier === "HTTP owner" ? "issue_reopened_via_comment" : "issue_commented") : await send(person, "Continue on a new thread.");
        expect(released[2]?.status).toBe("succeeded");
        expect(released[2]?.nativeSessionId).not.toBe(t.first.nativeSessionId);
        expect((await t.opens())[1]).toBe("thread/start:-");
        const [delivered] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
        expect(delivered?.runId).toBe(released[2]?.id);
      }
      return;
    }
    if (carrier.endsWith("task Retry")) {
      if (carrier === "handed-back task Retry") {
        expect(await t.drain()).toHaveLength(2);
        const [handback] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
        expect(handback?.evidence.continuationDelivery).toBe("exhausted");
      }
      const request = () => requestTaskRetry({ db, companyId, issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: failed!.id, idempotencyKey: randomUUID() });
      if (carrier === "handed-back task Retry") {
        await expect(request()).rejects.toMatchObject({ status: 409, details: { code: "saved_session_unverified" } });
        expect(await t.drain()).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-"]);
        return;
      }
      const retry = await request();
      expect(retry.accepted, JSON.stringify(retry)).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
      const attempts = await t.drain();
      if (mode === "resume") {
        expect(attempts.at(-1)?.status).toBe("succeeded");
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect.soft(await t.opens()).toEqual(["thread/start:-"]);
        expect.soft(await readFile(t.turns, "utf8")).toBe("turn\n");
        const [pending] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting.id));
        expect(pending).toMatchObject({ status: "deferred_issue_execution", runId: null });
        const [refused] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!));
        expect(refused).toMatchObject({ status: "failed", runId: null, error: "saved_session_unverified" });
        expect(attempts).toHaveLength(2);
      }
      return;
    }
    // A resolved wait can be returned once when admission itself reopens the task.
    // The next sweep must see the original writer, not a newly created pointer.
    if (resolvedWait) await t.drain();
    const runs = carrier === "newer send" ? await next(t, failed!.id, "comment") : await t.drain();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, waiting!.id));
    if (mode === "resume") {
      if (carrier === "newer send") {
        expect(runs[2]).toMatchObject({ status: "succeeded", contextSnapshot: { preTurnRetrySession: { id: pointer!.id, receivingRunId: runs[2]!.id } } });
        expect(runs[2]!.id).toBe(wake?.runId);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
        return;
      }
      const resumed = runs.at(-1)!;
      expect(wake).toMatchObject({ reason: resolvedWait ? "issue_commented" : "issue_execution_promoted", runId: resumed.id });
      expect(resumed).toMatchObject({ status: "succeeded", contextSnapshot: { preTurnRetrySession: { id: pointer!.id, receivingRunId: resumed.id } } });
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    } else {
      expect(await t.opens()).toEqual(["thread/start:-"]);
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(task?.status).toBe("blocked");
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(runs).toHaveLength(2);
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
      expect(action).toMatchObject({ outcome: "blocked", evidence: { continuationDelivery: "exhausted" } });
      expect(action?.nextAction).toMatch(/conversation/);
      expect(await t.drain()).toHaveLength(2);
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
        eq(issueComments.authorType, "system"), eq(issueComments.body, action!.nextAction)));
      expect(notices).toHaveLength(1);
      if (carrier === "other actor") {
        const other = randomUUID();
        await db.insert(authUsers).values({ id: other, name: "Another member", email: `${other}@example.test`,
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other,
          membershipRole: "operator", status: "active" });
        await expect(requestTaskRetry({ db, companyId, issueId, actorId: other, actorSource: "session",
          observedRunId: failed!.id, idempotencyKey: randomUUID() })).rejects.toMatchObject({ status: 403 });
        const [wrong] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: other,
          body: "Continue the check." }).returning();
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: other, payload: { issueId, commentId: wrong!.id },
          contextSnapshot: { issueId, taskKey: issueId, commentId: wrong!.id, wakeCommentId: wrong!.id, source: "issue.comment" } });
        expect(await t.drain()).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-"]);
        return;
      }
      // The owner's new message after the notice continues each waiting message
      // once in order, on a new thread, not the unverified one.
      if (carrier === "reset command") {
        const command = await issueService(db).addComment(issueId, "/new", { userId: t.owner }, { clientRequestId: randomUUID() });
        await deliverConversationComments(db, task!, heartbeat.wakeup);
        const reset = await t.drain();
        expect(await t.opens()).toEqual(["thread/start:-"]);
        expect(await readFile(t.turns, "utf8")).toBe("turn\n");
        expect(reset.at(-1)?.resultJson?.conversationReset).toBe(true);
        const [boundary] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(boundary?.conversationBoundaryCommentId).toBe(command.id);
        return;
      }
      if (carrier.startsWith("callback lost")) {
        // A pre-upgrade hand-back still has the old hold's wait reason.
        if (carrier === "callback lost on legacy wait") await writeDeferredExecutionWait(db, { companyId, requestId: waiting.id }, {
          reason: "execution_recovery", recoveryActionId: old!.id, message: "Waiting for the earlier run." });
        // Fail the new run's INSERT, not receipt admission. The wake has
        // committed before the post-commit callback tries to dispatch it.
        await db.execute(sql.raw(`create or replace function reject_new_run() returns trigger language plpgsql as $$ begin
          raise exception 'controller left after receipt commit'; end $$;
          create trigger reject_new_run before insert on heartbeat_runs for each row execute function reject_new_run()`));
        try {
          const comment = await issueService(db).addComment(issueId, "Continue after the update.", { userId: t.owner }, { clientRequestId: randomUUID() });
          await deliverConversationComments(db, task!, heartbeat.wakeup);
          const [signal] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${comment.id}`)));
          expect(signal).toMatchObject({ status: "deferred_issue_execution", runId: null });
          expect(await t.runs()).toHaveLength(2);
          if (carrier === "callback lost then withdrawn") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
          if (carrier === "callback lost then discarded") await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
            .where(eq(agentWakeupRequests.id, signal!.id));
        } finally { await db.execute(sql`drop trigger reject_new_run on heartbeat_runs`); }
        if (carrier.includes("then")) {
          expect(await t.drain()).toHaveLength(2);
          expect(await t.opens()).toEqual(["thread/start:-"]);
          return;
        }
      } else await next(t, failed!.id, "comment");
      const after = (await t.drain()).slice(2);
      const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, issueId),
        eq(issueComments.authorUserId, t.owner))).orderBy(asc(issueComments.createdAt));
      expect(comments.length).toBe(carrier === "newer send" ? 3 : 2);
      expect(after.map(row => row.contextSnapshot?.wakeCommentId)).toEqual(comments.map(row => row.id));
      expect(after.every(row => row.status === "succeeded" && row.nativeSessionId === after[0]!.nativeSessionId)).toBe(true);
      expect.soft(after[0]!.nativeSessionId).not.toBe(t.first.nativeSessionId);
      expect(await t.opens()).toEqual(["thread/start:-", "thread/start:-", ...comments.slice(1).map(() => t.resume)]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\n".repeat(comments.length + 1));
    }
  }, 60_000);

  realProcessIt("a real /new command resets instead of resuming after a failed start", async () => {
    const t = await open("chat");
    await neverAttached(t);
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const command = await issueService(t.db).addComment(t.issueId, "/new", { userId: t.owner }, { clientRequestId: randomUUID() });
    await deliverConversationComments(t.db, task!, t.heartbeat.wakeup);
    const after = await t.drain();
    expect(after.at(-1)?.resultJson?.conversationReset).toBe(true);
    const [reset] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(reset).toMatchObject({ conversationBoundaryCommentId: command.id, conversationSessionGeneration: task!.conversationSessionGeneration + 1 });
    expect(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId))).toHaveLength(0);
    expect(await t.opens()).toEqual(["thread/start:-"]);
  }, 60_000);

  realProcessIt("run-detail Retry adopts a queued pre-turn recovery without resetting the conversation", async () => {
    const t = await open(undefined, true);
    const source = await neverAttached(t);
    t.edits.holdClaim = true;
    const decision = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: source, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const queued = (await t.runs())[2]!;
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: source, contextSnapshot: {
      wakeReason: "issue_recovery_action_restored", preTurnRetrySession: { receivingRunId: queued.id, lastRunId: t.first.id } } });
    const click = () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: source, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId },
      contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });
    expect((await click())?.id).toBe(queued.id);
    expect((await click())?.id).toBe(queued.id);
    const after = (await t.runs())[2]!;
    t.edits.holdClaim = false;
    const runs = await t.drain();
    expect.soft(after.contextSnapshot).toEqual(queued.contextSnapshot);
    expect.soft(runs[2]?.status).toBe("succeeded");
    const receipts = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.runId, queued.id),
      eq(agentWakeupRequests.reason, "retry_failed_run")));
    expect.soft(receipts).toMatchObject([{ status: "coalesced", requestedByActorId: t.owner, payload: { runDetailRetryOfRunId: source } }]);
    expect(runs).toHaveLength(3);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);

  realProcessIt.each(["resume", "reset", "replaced"])("upgrade with a pending keep from the previous writer: %s", async mode => {
    const t = await open("chat");
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed?.resultJson?.failureCause).toBe("native_predecessor_retirement_unproven");
    const decision = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: failed!.id, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    if (decision.kind !== "continued") return;
    // The previous release recorded session=kept without persisting a pointer ID.
    const [old] = await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} #- '{freshContinuation,preTurnWriter}'` })
      .where(eq(issueRecoveryActions.id, decision.recoveryActionId)).returning();
    expect(old!.evidence).toMatchObject({ freshContinuation: { session: "kept" }, continuationDelivery: "pending" });
    const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    if (mode !== "resume") expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    if (mode === "replaced") await t.db.insert(agentTaskSessions).values({ ...pointer!, id: randomUUID(), createdAt: new Date(), updatedAt: new Date() });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const runs = await t.drain();
    const [action] = await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, old!.id));
    if (mode !== "resume") {
      expect(runs).toHaveLength(2);
      expect(await t.opens()).toEqual(["thread/start:-"]);
      expect(action).toMatchObject({ outcome: "blocked", evidence: { continuationDelivery: "exhausted" } });
      expect(action?.nextAction).toMatch(/conversation/);
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(task?.status).toBe("blocked");
    } else {
      expect(action?.evidence).toMatchObject({ continuationDelivery: "delivered", freshContinuation: { preTurnWriter: { id: pointer!.id } } });
      expect(runs[2]?.status).toBe("succeeded");
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    }
  }, 60_000);

  realProcessIt.each(["missing", "replaced"])("Reset between a recovery decision and delivery: %s writer", async change => {
    const t = await open(undefined, true);
    const id = await neverAttached(t);
    const decision = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: id, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    const [before] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    // Even a new row naming the same thread cannot inherit an earlier decision.
    if (change === "replaced") await t.db.insert(agentTaskSessions).values({ ...before!, id: randomUUID() });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    expect(await t.drain()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-"]);
    expect(await t.holds()).toMatchObject([{ evidence: { continuationDelivery: "invalidated" } }]);
  }, 60_000);

  realProcessIt("the kept provider thread survives an idle close and a failed attachment", async () => {
    const t = await open("chat", true, true);
    expect(t.closed).toEqual([t.first.id]);
    const id = await neverAttached(t);
    const runs = await next(t, id, "comment");
    expect(runs[2]?.status, runs[2]?.error ?? "continued").toBe("succeeded");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);

  realProcessIt("after the retried turn reaches its tool cap, its successor resumes the new writer", async () => {
    const t = await open(undefined, true);
    const id = await neverAttached(t);
    await writeFile(t.mode, "cap");
    const [, , retried, scheduled] = await next(t, id, "system");
    expect(retried?.contextSnapshot?.preTurnRetrySession).toMatchObject({ lastRunId: t.first.id, receivingRunId: retried?.id });
    const [result] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, retried!.id));
    expect(await verifiedTurnSignalSequence(t.db, retried!, result!.turnId, NATIVE_TOOL_CALL_LIMIT_NOTICE)).not.toBeNull();
    expect(scheduled).toMatchObject({ status: "scheduled_retry", retryOfRunId: retried!.id, scheduledRetryReason: "pi_tool_call_limit_reached" });
    const [writer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    expect(writer?.lastRunId).toBe(retried!.id);
    await writeFile(t.mode, "ok");
    await t.heartbeat.promoteDueScheduledRetries(scheduled!.scheduledRetryAt!);
    const continued = (await t.drain()).find(run => run.id === scheduled!.id);
    expect(continued?.status, continued?.error ?? "continued").toBe("succeeded");
    expect(continued?.contextSnapshot).not.toHaveProperty("preTurnRetrySession");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\nturn\n");
  }, 60_000);

  realProcessIt("a failed attach cannot erase a provider turn, result, or outstanding request", async () => {
    const t = await open("chat");
    const id = await neverAttached(t);
    const untouched = (companyId = t.companyId) => nativeSessionUntouchedBySourceRun(t.db, { companyId, runId: id });
    expect(await untouched()).toBe(true);
    expect(await untouched(randomUUID())).toBe(false);
    for (const resultJson of [{ executionRecovery: { providerWorkStarted: true } }, { firstTurnDispatchCommitted: true },
      { nativeResult: { summary: "Recorded work" } }]) {
      await t.db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, id));
      expect(await untouched()).toBe(false);
    }
    await t.db.update(heartbeatRuns).set({ resultJson: null, runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,pendingRuntimeRequests}', '[{"kind":"user_input"}]'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(false);
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,pendingRuntimeRequests}', '[]'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(true);
    for (const eventType of ["turn.submitted", "item.completed", "tool.execution.completed", "turn.completed", "run.result.proposed"]) {
      // Roll each independent contrary fact back: one must suffice without turn.accepted.
      const rollback = new Error("rollback probe");
      await expect(t.db.transaction(async tx => {
        await tx.insert(heartbeatRunEvents).values({ runId: id, companyId: t.companyId, agentId: t.agentId, seq: 1, eventType });
        expect(await nativeSessionUntouchedBySourceRun(tx, { companyId: t.companyId, runId: id })).toBe(false);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson},
      '{sessionCheckpoint,providerSessionId}', '"different-thread"'::jsonb)` }).where(eq(heartbeatRuns.id, id));
    expect(await untouched()).toBe(false);
  }, 60_000);

  realProcessIt("an ingress failure followed by a refused predecessor still resumes the original chat", async () => {
    const t = await open("chat");
    const id = await neverAttached(t);
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, , failed] = await next(t, id, "comment");
    expect(failed).toMatchObject({ status: "failed", errorCode: "adapter_failed", nativeSessionId: t.first.nativeSessionId,
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    const runs = await next(t, failed!.id, "system");
    expect(runs[3]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 60_000);

  realProcessIt("an inconclusive provider check is not a before-turn receipt", async () => {
    const t = await open("chat");
    t.edits.beforeResume = async () => {
      delete t.edits.beforeResume;
      await runRemoteProviderVerification(async () => {
        const check = spawnSync(join(t.root, "missing-verifier"), [], { encoding: "utf8" });
        if (check.error) throw check.error;
        return { exitCode: check.status, signal: check.signal, timedOut: false, stdout: check.stdout, stderr: check.stderr };
      }, "provider pack");
    };
    const [, failed] = await t.wake();
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed!.id));
    expect(owner?.failureDetail?.originalFailureCode).toBe("runner_remote_provider_verification_unavailable");
    expect(owner?.failureDetail).not.toHaveProperty("beforeFirstTurn");
    expect(await nativeSessionUntouchedBySourceRun(t.db, { companyId: t.companyId, runId: failed!.id })).toBe(false);
    expect(await t.opens()).toEqual(["thread/start:-"]);
  }, 60_000);

  realProcessIt.each(["follow-up", "task Retry"])("an authority archive failure before the turn preserves the saved conversation: %s", async start => {
    const t = await open("chat", start === "task Retry");
    let retrySource: string | undefined;
    if (start === "task Retry") {
      t.edits.beforeResume = async execution => {
        delete t.edits.beforeResume;
        await refuseRetirement(t, execution.binding.runId);
      };
      const [, prior] = await t.wake();
      expect(prior?.resultJson).toMatchObject({ failureCause: "native_predecessor_retirement_unproven" });
      retrySource = prior!.id;
    }
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await remoteWriter(t, execution.binding.runId);
      const archive = join(t.root, "empty", "archive");
      const moved = spawnSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT, "paperclip-runner-authority-archive",
        join(t.root, "empty", "runner-state.json"), archive, join(archive, "runner-state.json")]);
      if (moved.status !== 0) throw new Error("native_session_recovery_failed: runner_remote_authority_archive_failed");
    };
    const failed = (retrySource ? await next(t, retrySource, start) : await t.wake()).at(-1);
    if (retrySource) expect(failed?.contextSnapshot?.taskRetryRequestId).toBeTruthy();
    expect(failed, failed?.error ?? "archive").toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: t.first.nativeSessionId });
    expect(failed!.error).toContain("runner_remote_authority_archive_failed");
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed!.id));
    expect(owner).toMatchObject({ attempt: 1, resultId: null, failureDetail: { providerEventsExist: false } });
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const runs = await next(t, failed!.id, "system");
    expect(runs.at(-1)?.contextSnapshot?.wakeReason).toBe("issue_recovery_action_restored");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(runs.at(-1)!.status).toBe("succeeded");
    expect(owner!.failureDetail?.beforeFirstTurn).toBe(true);
  }, 60_000);
  realProcessIt.each([
    ["manual", false], ["forced manual", true], ["assignment", true], ["comment", false], ["monitor", false],
  ] as const)("run Retry after failed setup: %s wake, reset %s", async (kind, fresh) => {
    const t = await open(undefined, true);
    const { agentId, heartbeat, issueId, owner } = t;
    // Lose the preparation write before native selection. Neither the provider
    // nor completion's task-session publisher has been entered at this point.
    await t.db.execute(sql.raw(`create or replace function refuse_preparation() returns trigger language plpgsql as $$ begin
      raise exception 'setup ledger unavailable'; end $$;
      create trigger refuse_preparation before update of usage_json on heartbeat_runs for each row
        when (new.status = 'running' and new.usage_json ? 'ledgerScope') execute function refuse_preparation()`));
    const wake = async () => {
      if (kind === "comment") return next(t, t.first.id, "comment");
      if (kind === "monitor") {
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
          requestedByActorType: "system", requestedByActorId: "heartbeat_scheduler", payload: { issueId, source: "scheduled" },
          contextSnapshot: { issueId, source: "issue.monitor", wakeReason: "issue_monitor_due" } });
      } else if (kind === "assignment") {
        await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, mutation: "update" },
          contextSnapshot: { issueId, source: "issue.update", wakeReason: "issue_assigned" } });
      } else {
        await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true,
          requestedByActorType: "user", requestedByActorId: owner, payload: { issueId },
          contextSnapshot: { triggeredBy: "board", actorId: owner, responsibleUserId: owner, forceFreshSession: fresh } });
      }
      return t.drain();
    };
    const runs = await wake().finally(() => t.db.execute(sql`drop trigger refuse_preparation on heartbeat_runs`));
    const failed = runs[1]!;
    expect(failed?.contextSnapshot?.forceFreshSession === true).toBe(kind === "forced manual");
    expect(failed).toMatchObject({ status: "failed", runtimeMode: "legacy",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(runs).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    expect(pointer?.sessionParamsJson?.sessionId).toBe(t.first.nativeSessionId);
    const [, , retried] = await next(t, failed.id, "run Retry");
    expect(retried?.status, retried?.error ?? "retry").toBe("succeeded");
    expect.soft(retried?.nativeSessionId === t.first.nativeSessionId).toBe(!fresh);
    expect(await t.opens()).toEqual(["thread/start:-", fresh ? "thread/start:-" : t.resume]);
  }, 60_000);

  realProcessIt.each(["resume", "reset during setup"])("a failed Runner bootstrap before native selection: %s", async mode => {
    const t = await open("chat", true);
    t.edits.beforeDispatch = async () => {
      delete t.edits.beforeDispatch;
      if (mode !== "resume") t.edits.duringSetup = async () => {
        delete t.edits.duringSetup;
        await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      };
      throw new Error("Workspace preparation failed before selection");
    };
    const [, failed, continuation] = await t.wake();
    expect(failed).toMatchObject({ status: "failed", runtimeMode: "legacy", runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    const source = { companyId: t.companyId, runId: failed!.id };
    for (const change of [
      { resultJson: sql`${heartbeatRuns.resultJson} #- '{executionRecovery,providerWorkStarted}'` },
      { runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{adapterDispatch,adapterType}', '"process"'::jsonb)` },
    ]) {
      const rollback = new Error("rollback probe");
      await expect(t.db.transaction(async tx => {
        await tx.update(heartbeatRuns).set(change).where(eq(heartbeatRuns.id, source.runId));
        expect(await nativeSessionUntouchedBySourceRun(tx, source)).toBe(false);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    expect(continuation?.retryOfRunId).toBe(source.runId);
    expect(await t.opens()).toEqual(mode === "resume" ? ["thread/start:-", t.resume] : ["thread/start:-"]);
    expect(continuation).toMatchObject({ status: mode === "resume" ? "succeeded" : "failed", nativeSessionId: t.first.nativeSessionId });
    expect(await readFile(t.turns, "utf8")).toBe(mode === "resume" ? "turn\nturn\n" : "turn\n");
  }, 60_000);
  realProcessIt.each(["duringSetup", "afterResume"] as const)("Reset Sessions wins before the retry's first turn: %s", async phase => {
    const t = await open("chat");
    const id = await neverAttached(t);
    t.edits[phase] = async () => {
      delete t.edits[phase];
      expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    };
    const runs = await next(t, id, "comment");
    expect(await readFile(t.turns, "utf8")).toBe("turn\n");
    expect(runs[2]?.errorCode).toBe("native_checkpoint_resume_refused");
    expect(await t.opens()).toEqual(phase === "duringSetup" ? ["thread/start:-"] : ["thread/start:-", t.resume]);
    expect(await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId))).toHaveLength(0);
  }, 60_000);
  realProcessIt.each(["system", "task Retry", "changed workspace", "run Retry", "comment", "/new"])("unsettled predecessor, then %s", async carrier => {
    const t = await open("chat", carrier === "task Retry");
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed, failed?.error ?? "retirement").toMatchObject({ status: "failed", errorCode: "adapter_failed",
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    expect(failed!.error).toContain("runner_port_holder_owner_not_settled");
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const runs = await next(t, failed!.id, carrier === "changed workspace" ? "task Retry" : carrier);
    const continued = runs[2];
    expect(runs).toHaveLength(3);
    if (carrier === "changed workspace") {
      expect(await t.opens()).toEqual(["thread/start:-"]);
      expect(continued!.errorCode).toBe("native_checkpoint_resume_refused");
      const [saved] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
      expect(saved?.sessionParamsJson?.sessionId).toBe(t.first.nativeSessionId);
      return;
    }
    expect(await t.opens()).toEqual(["thread/start:-", carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(continued!.status, continued!.error ?? "reply").toBe("succeeded");
    if (carrier !== "/new") expect(continued!.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);
});
