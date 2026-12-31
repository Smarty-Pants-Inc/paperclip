import { spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { WebSocketServer } from "ws";
import { expect } from "vitest";
import { agentWakeupRequests, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { DurablePrpControlPlane, type DurablePrpCheckpoint, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { insertMigratedNativeRunnerCheckpoint } from "../../services/native-runtime/native-runner-checkpoint.js";
import { nativeSessionFailureSourceCode } from "../../services/native-runtime/native-session-executor.js";
import { rebindNativeSessionCheckpoint } from "../../services/native-runtime/native-session-resume.js";
import { piConversationFixture } from "./pi-crash-continuation.fork.js";
import { ensureFreshContinuation } from "../../services/fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../../services/execution-recovery-resolution.js";
import { requestTaskRetry } from "../../services/task-retry.js";
import { retireSandboxRunnerPortHolders } from "../../services/native-runtime/sandbox-runner-port-holders.js";

export type Task = Awaited<ReturnType<ReturnType<typeof piConversationFixture>>>;

// A live holder with an unsettled outbox. Run both inventory and process probes on the test's own child.
export async function refuseRetirement(t: Task, runId: string) {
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
export async function neverAttached(t: Task, activeRunId?: string) {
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

export async function remoteWriter(t: Task, runId: string) {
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

export async function next(t: Task, failedId: string, carrier: string) {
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

export async function saveCommentBeforeRelease(t: Task, id: string, remote = true) {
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
