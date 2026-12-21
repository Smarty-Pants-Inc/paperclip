import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a Stop on a run with nothing to stop", () => {
  const h = createAttentionServiceHarness();

  it("settles a pending Stop cancelled promptly instead of blocking on a remote session", async () => {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany("");
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } })
      .where(eq(agents.id, workerId));
    const issueId = await h.insertIssue({ companyId, identifier: "STOP-1", title: "Stop before provider session",
      status: "todo", assigneeAgentId: workerId });
    const runId = randomUUID(), intentAuditId = randomUUID();
    const intentId = `native-cancellation:${randomUUID()}`;
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", scopeKind: "issue", contextSnapshot: { issueId }, startedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      resultJson: {
        nativeCancellation: {
          schema: "paperclip.native-cancellation.v1", intentId, intentAuditId, companyId, runId, issueId,
          scope: "run", reasonCode: "cancellation_run_only", effects: ["release_run_resources"],
          dispatchState: "pending", dispatched: false, decisionId: null, recordedAt: new Date().toISOString(),
        },
      },
    });
    await db.insert(nativeRunFinalizations).values({
      runId, companyId, issueId, phase: "observed", attempt: 1, controllerGeneration: 1,
    });
    await db.insert(activityLog).values({
      id: intentAuditId, companyId, actorType: "system", actorId: "native-session-cancellation",
      action: "native.cancellation_intent_recorded", entityType: "heartbeat_run", entityId: runId,
      runId, agentId: workerId,
    });
    const dispositions = await claimNativeRestartRecoveries({ db, restartKind: "startup", runIds: [runId], now: new Date() });
    expect(dispositions).not.toEqual([expect.objectContaining({ reason: "native_stop_requires_existing_remote_session" })]);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(run).toMatchObject({ status: "cancelled", errorCode: null,
      resultJson: { nativeCancellation: { dispatchState: "acknowledged", dispatched: false, beforeProviderTurn: true } } });
    expect(owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_retry_cancelled" });
  }, 30_000);
});
