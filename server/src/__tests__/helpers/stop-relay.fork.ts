import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentWakeupRequests, completionContracts, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { finalizeNativeRun } from "../../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";

/** Supply only the pre-provider gate result; let the retry writer create
 * the linked system receipt and the real dispatch adapter promote it. */
export async function scheduleNoticeRetry(db: Db, companyId: string, issueId: string, reason: string, promote = true) {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
  const now = new Date();
  const directory = reason === "agent_directory_busy";
  const kind = directory ? "agent_directory_wait" : reason === "workspace_busy" ? "workspace_wait" : "ai_connection_wait";
  const marker = directory ? "preparationWaitDeferredWhileAssignee" : reason === "workspace_busy"
    ? "workspaceBusyDeferredWhileAssignee" : "aiConnectionBusyDeferredWhileAssignee";
  await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
  const setup = reason === "runner_revision_wait" || reason === "storage_unavailable_wait";
  const errorCode = reason === "ai_connection_pool_wait" ? "ai_connection_pool_exhausted"
    : reason === "runner_revision_wait" ? "runner_revision_mismatch" : reason === "storage_unavailable_wait" ? "storage_unavailable" : reason;
  const status = setup ? "failed" : "cancelled";
  await db.update(heartbeatRuns).set({ status, startedAt: now, finishedAt: now, errorCode,
    contextSnapshot: setup ? run!.contextSnapshot : { ...run!.contextSnapshot, [marker]: true },
    resultJson: setup ? { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }
      : { executionRecovery: { kind, providerWorkStarted: false }, cancellation: { source: "control_plane", expected: true,
      initiator: { type: "system" }, reason: "Waiting for a resource", recordedAt: now.toISOString() } },
  }).where(eq(heartbeatRuns.id, run!.id));
  await db.update(agentWakeupRequests).set({ status, finishedAt: now }).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
  const retry = await heartbeatService(db).scheduleBoundedRetry(run!.id, { now, retryReason: reason,
    wakeReason: `${reason.replace(/_wait$/, "")}_retry`,
    delayMs: 60_000, maxAttempts: 4, preserveWakeContext: directory });
  expect(retry.outcome).toBe("scheduled");
  if (retry.outcome !== "scheduled") throw new Error("Expected scheduled resource retry");
  if (promote) expect(await createRunDispatch(db).promoteScheduledRetry({ companyId, runId: retry.run.id,
    now: retry.run.scheduledRetryAt! })).toMatchObject({ outcome: "promoted" });
  return retry.run;
}

export function agentIssueApp(db: Db, companyId: string, agentId: string, runId: string) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "agent", companyId, agentId, runId, source: "agent_jwt" };
    next();
  });
  app.use("/api", issueRoutes(db, {} as never));
  app.use(errorHandler);
  return app;
}

/** Start from a real outbox delivery with process admission closed. Supply
 * the recipient's runtime binding, not a manufactured stop marker or intent. */
export async function acknowledgeBlockedNotice(db: Db, companyId: string, issueId: string, path: string, wait?: string) {
  const read = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const before = await read();
  expect(before.status).toBe("blocked");
  expect(before.unblockDescriptor).toBeTruthy();
  await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
  if (wait) await scheduleNoticeRetry(db, companyId, issueId, wait);
  const turns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
  expect(turns).toMatchObject([{ status: "queued", contextSnapshot: { stopRelay: true } }]);
  const { id: runId, agentId, wakeupRequestId } = turns[0]!;
  await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, wakeupRequestId!));
  if (path === "checkout" || path.startsWith("PATCH")) {
    const app = agentIssueApp(db, companyId, agentId, runId);
    if (path === "checkout") {
      await request(app).post(`/api/issues/${issueId}/checkout`).send({ agentId, expectedStatuses: ["blocked"] }).expect(409);
    } else {
      const blockerId = randomUUID();
      if (path === "PATCH edge") await db.insert(issues).values({ id: blockerId, companyId, title: "Another prerequisite",
        status: "in_progress", assigneeAgentId: agentId, responsibleUserId: before.responsibleUserId });
      const patch = path === "PATCH status" ? { status: "in_progress" } : path === "PATCH edge" ? { blockedByIssueIds: [blockerId] }
        : { unblockDescriptor: { owner: { agentId }, action: "Replace the instruction" } };
      const response = await request(app).patch(`/api/issues/${issueId}`).send(patch);
      expect(response.status, response.body.error).toBe(409);
    }
  } else {
    const contractId = randomUUID(), sessionId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 2,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Respond", criteria: [{ id: "objective", requirement: "Respond" }] },
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId,
      runnerInstanceId: contractId, completionContractId: contractId, completionContractSha256: contractId }).where(eq(heartbeatRuns.id, runId));
    const identity = { companyId, issueId, agentId, runId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId, completionContractSha256: contractId,
      sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: contractId });
    await port.completeRun({ callerResultId: randomUUID(), result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
      continuation: { kind: "response_wake", summary: "Wait for input", idempotencyKey: `response:${runId}` } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded", turnTerminalState: "completed", runTerminalState: "succeeded" } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(await db.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))
      .toEqual([{ phase: "committed" }]);
  }
  expect(await read()).toMatchObject({ status: "blocked", unblockDescriptor: before.unblockDescriptor,
    blockedTransitionAt: before.blockedTransitionAt, blockedOwnerNotifiedAt: before.blockedOwnerNotifiedAt });
}
