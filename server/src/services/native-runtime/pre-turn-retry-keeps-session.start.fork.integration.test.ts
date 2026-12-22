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
import { next, neverAttached, refuseRetirement, remoteWriter, saveCommentBeforeRelease, type Task } from "../../__tests__/helpers/pre-turn-retry-fixture.js";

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

});
