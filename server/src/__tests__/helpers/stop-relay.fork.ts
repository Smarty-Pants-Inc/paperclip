import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentWakeupRequests, completionContracts, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { finalizeNativeRun } from "../../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";

/** Start from a real outbox delivery with process admission closed. Supply
 * the recipient's runtime binding, not a manufactured stop marker or intent. */
export async function acknowledgeBlockedNotice(db: Db, companyId: string, issueId: string, path: string) {
  const read = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const before = await read();
  expect(before.status).toBe("blocked");
  expect(before.unblockDescriptor).toBeTruthy();
  await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
  const turns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)));
  expect(turns).toMatchObject([{ status: "queued", contextSnapshot: { stopRelay: true } }]);
  const { id: runId, agentId, wakeupRequestId } = turns[0]!;
  await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, wakeupRequestId!));
  if (path === "checkout") {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", companyId, agentId, runId, source: "agent_jwt" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    await request(app).post(`/api/issues/${issueId}/checkout`).send({ agentId, expectedStatuses: ["blocked"] }).expect(409);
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
