import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  statusDecisions,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import type { PrpStructuredRunResult, PrpTerminalState } from "../../vendor/paperclip-runner/index.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
if (!embeddedPostgresSupport.supported) {
  console.warn(`Skipping embedded Postgres native monitor-review tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`);
}

describeEmbeddedPostgres("native monitor wait on an in_review task without pending governance", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-monitor-review-");
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => { await temporary?.cleanup(); });

  async function fixture() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const contractId = randomUUID();
    const sourceInstanceId = randomUUID();
    const contractSha = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Monitor review", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Wait on a monitor while in review", status: "in_review",
      assigneeAgentId: agentId, workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "result-worker-v1",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", objective: "Wait for checks", criteria: [] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, runtimeMode: "native", status: "running",
      nativeIssueId: issueId, nativeSessionId: runId, runnerInstanceId: sourceInstanceId,
      completionContractId: contractId, completionContractSha256: contractSha,
      contextSnapshot: { issueId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    const binding = { companyId, agentId, issueId, runId };
    const authority = new PaperclipRunnerToolAuthority(db, binding);
    const nextCheckAt = new Date(Date.now() + 60_000).toISOString();
    await authority.execute({
      tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: randomUUID(), monitor: { nextCheckAt, notes: "Wait for the next check" } },
    });
    const read = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    expect(await read()).toMatchObject({ status: "in_review", monitorNextCheckAt: new Date(nextCheckAt) });

    const result: PrpStructuredRunResult = {
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "yielded",
      summary: "Waiting for the scheduled check.",
      completionClaim: {
        contractRevision: "test",
        objectiveSatisfied: false,
        criteria: [],
        remainingWork: [{ description: "Wait for the scheduled check", blocksCompletion: true }],
      },
      continuation: { kind: "monitor", summary: "Wait for the scheduled check", idempotencyKey: `wait:${issueId}` },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
    };
    const terminal: PrpTerminalState = {
      schema: "paperclip.prp.terminal.v1",
      turnTerminalState: "completed",
      runTerminalState: "succeeded",
      reportedWorkDisposition: "yielded",
    };
    const finish = async () => {
      await nativeCompletionFeedback(db, runId, result);
      const port = new PaperclipControlPlanePort(db, {
        companyId, issueId, runId, agentId, sessionId: runId,
        completionContractId: contractId, completionContractSha256: contractSha,
        sourceInstanceId, controlPlaneSourceInstanceId: "monitor-review-test",
      });
      await port.completeRun({ result, terminal, callerResultId: `${runId}:result` });
      const finalized = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      return { finalized, coordinator, decisions };
    };
    return { companyId, agentId, issueId, runId, read, finish };
  }

  it("ends in_progress when the run's own finish reports yielded with a monitor and nothing is pending", async () => {
    const value = await fixture();
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "scheduled_monitor_waiting" })]);
    expect(await value.read()).toMatchObject({ status: "in_progress" });
  });

  it("keeps in_review while a review stage is pending", async () => {
    const value = await fixture();
    await db.update(issues).set({
      executionState: {
        status: "pending", currentStageId: randomUUID(), currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "user", userId: randomUUID(), agentId: null },
        returnAssignee: { type: "agent", agentId: value.agentId, userId: null },
        reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null,
        monitor: null, changesRequestedCount: 0,
      },
    }).where(eq(issues.id, value.issueId));
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "governed_gate_pending" })]);
    expect(await value.read()).toMatchObject({ status: "in_review" });
  });

  it("keeps in_review while an interaction card is open", async () => {
    const value = await fixture();
    await db.insert(issueThreadInteractions).values({
      companyId: value.companyId, issueId: value.issueId, kind: "request_confirmation",
      status: "pending", title: "Review the waiting work", summary: "Approve or continue work",
      payload: { version: 1, prompt: "Approve or continue work" },
    });
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "governed_gate_pending" })]);
    expect(await value.read()).toMatchObject({ status: "in_review" });
  });
});
