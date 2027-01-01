import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, completionContracts, heartbeatRuns, issues, issueTreeHolds, statusDecisions, workAssessments } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import type { NativeEvidenceAssessment } from "./evidence-classifier.js";
import { finalizeNativeRun, resolveNativeFinalizerStatus } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describeEmbeddedPostgres("native status authority", () => {
  const ctx = useEmbeddedPostgres("native-blocker-decisions-");

  async function finish(owner: "system" | "agent" | "external", priorRetries = 0, paused = false) {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Blocker");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const sourceInstanceId = randomUUID(), completionContractId = randomUUID();
    const completionContractSha256 = `contract-${completionContractId}`;
    await db.insert(agents).values({
      id: agentId, companyId, name: "Writer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" },
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Record totals", status: "in_progress",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId,
    });
    await db.insert(completionContracts).values({
      id: completionContractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "v1", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", canonicalSha256: completionContractSha256,
      contractJson: { revision: "1", objective: "Record totals", criteria: [{ id: "objective", requirement: "Save" }] },
      createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, issueId, status: "running", runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: sourceInstanceId,
      completionContractId, completionContractSha256,
      contextSnapshot: { issueId, taskKey: issueId, wakeReason: "issue_assigned",
        executionRetryAccounting: { version: 1, failureRetries: priorRetries, maxTurnContinuations: 0 } },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const identity = { companyId, issueId, agentId, runId, sessionId };
    const port = new PaperclipControlPlanePort(db, {
      ...identity, completionContractId, completionContractSha256, sourceInstanceId, controlPlaneSourceInstanceId: "blocker-test",
    });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
    await port.completeRun({
      turnId: `turn-${runId}`, callerResultId: `result-${runId}`,
      terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded",
        reportedWorkDisposition: "blocked" },
      result: {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked", summary: "Totals need saving.",
        completionClaim: { contractRevision: "1", objectiveSatisfied: false,
          criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
          remainingWork: [{ description: "Save totals", blocksCompletion: true }] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [],
        blocker: { owner: { kind: owner, name: owner === "agent" ? "Writer" : "Service" }, scope: "task_wide",
          reasonCode: owner === "system" ? "environment_unavailable" : "work_incomplete",
          unblockAction: owner === "system" ? "Retry the run." : "Save the ledger." },
      },
    });
    if (paused) await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });

    const [saved] = await db.select({ decision: statusDecisions.decisionJson, assessment: workAssessments.assessmentJson })
      .from(statusDecisions).innerJoin(workAssessments, eq(statusDecisions.assessmentId, workAssessments.id))
      .where(eq(statusDecisions.runId, runId));
    const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
    // Replay this run's actual assessment at the arbitration boundary too: the
    // chat projection replaces its reason, and the two retry gates can overlap.
    function gated(flags: Partial<Parameters<typeof resolveNativeFinalizerStatus>[0]>) {
      return resolveNativeFinalizerStatus({
        assessment: saved!.assessment as unknown as NativeEvidenceAssessment, agentId, priorIssueStatus: "in_progress",
        terminalState: "succeeded", workspaceFinalizeStatus: "succeeded", ...flags,
      });
    }
    return { agentId, decision: saved!.decision, retries, gated };
  }

  it("continues a system environment blocker, bounded, and never for a paused task or chat", async () => {
    const first = await finish("system");
    const cause = "native_environment_blocker";
    expect(first.decision).toMatchObject({ statusAction: "preserve", reasonCode: cause,
      effects: [{ kind: "schedule_retry", cause, summary: "Continue the task.", agentId: first.agentId }] });
    expect(first.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: cause, agentId: first.agentId }]);
    const spent = await finish("system", 2);
    expect(spent.decision).toMatchObject({ toStatus: "blocked", reasonCode: "native_environment_blocker_exhausted",
      unblockDescriptor: { owner: "board" } });
    expect(spent.retries).toHaveLength(0);
    for (const held of [{ hasActivePauseHold: true }, { isConversation: true }, { environmentBlocker: false }]) {
      expect(first.gated({ environmentBlocker: true, ...held })).toMatchObject({ reasonCode: "task_wide_blocker_bound" });
    }
  });

  it("continues a blocker the agent owns once, then hands it to the board, and never binds it back to the agent", async () => {
    const first = await finish("agent");
    const cause = "native_agent_blocker_continuation";
    expect(first.decision).toMatchObject({ statusAction: "preserve", reasonCode: cause,
      effects: [{ kind: "schedule_retry", cause, summary: "Continue the task once.", agentId: first.agentId }] });
    expect(first.retries).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: cause, agentId: first.agentId }]);
    for (const handoff of [await finish("agent", 1), await finish("agent", 0, true), await finish("external")]) {
      expect(handoff.decision).toMatchObject({ toStatus: "blocked", reasonCode: "native_agent_blocker_needs_person",
        unblockDescriptor: { owner: "board", action: "Save the ledger." },
        effects: [{ kind: "bind_blocker", owner: "board", action: "Save the ledger." }] });
      expect(handoff.retries).toHaveLength(0);
    }
    for (const held of [{ isConversation: true }, { agentBlockerRecoverable: false }]) {
      expect(first.gated({ agentBlockerRecoverable: true, ...held })).toMatchObject({ reasonCode: "task_wide_blocker_bound" });
    }
  });
});
