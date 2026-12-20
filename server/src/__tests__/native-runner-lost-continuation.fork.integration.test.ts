// test-budget:allow-standalone-db: fork-only caught RED for the fork's runner-lost turn note; the owning finalizer suite is upstream and fork cases may not extend it
// Fork: when a Runner is lost in the middle of a tool call and the restored turn fails with no error text, the failed
// turn's message and the task's own continuation name the lost Runner, the tool call and the one-batch advice. The
// disk-full note and an ordinary failed turn without a Runner replacement stay unchanged.
// Real PostgreSQL, the real control-plane port, the real finalizer, arbiter and committer; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issues,
  nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE } from "../services/native-runtime/native-sandbox-disk-full.js";

describe("a Runner lost in the middle of a tool call names it in the failed turn and continuation (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-runner-lost-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Runner lost", issuePrefix: "RUN", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Shipping worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" } });
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  /** One failed Pi turn, its result and a lost-Runner marker, then the real finalizer, arbiter and committer. */
  async function failedTurn(options: { loss?: "mid_tool_call" | "disk_full"; toolCalls?: string[] } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), contractId = randomUUID();
    const contractSha256 = `contract-${contractId}`, turnId = `turn-${runId}`;
    const revision = CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision;
    await db.insert(issues).values({ id: issueId, companyId, title: "Run the heavy checks", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "runner-lost", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision, objective: "Run the heavy checks", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contractId,
      completionContractSha256: contractSha256,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
      completionContractSha256: contractSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "runner-lost-test" });
    await port.openRun({ identity: { companyId, agentId, issueId, runId, sessionId }, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review" as const,
      summary: "The checks were interrupted before they finished.",
      completionClaim: { contractRevision: revision, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "unknown" as const, evidenceRefs: [] }],
        remainingWork: [{ description: "Run the heavy checks", blocksCompletion: true }] },
      evidence: [], verification: [], attentionRequests: [] };
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const,
      reportedWorkDisposition: "needs_review" as const };
    await port.completeRun({ result, terminal, turnId, callerResultId: `${runId}:result` });
    const loss = options.loss === "disk_full"
      ? { sandboxDiskFull: { observedAt: new Date().toISOString() } }
      : options.loss === "mid_tool_call"
        ? { nativeRunnerLost: { toolCalls: options.toolCalls ?? ["vitest"], observedAt: new Date().toISOString(),
          exitCode: null, signal: null } }
        : {};
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(heartbeatRuns).set({ status: "failed", error: options.loss === "disk_full" ? NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE : null, errorCode: null,
      resultJson: { ...(current!.resultJson && typeof current!.resultJson === "object" ? current!.resultJson as Record<string, unknown> : {}), ...loss } })
      .where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const wake = wakes.find(entry => (((entry.payload as Record<string, unknown> | null)?._paperclipWakeContext as
      Record<string, unknown> | undefined)?.nativeStatusRetry as Record<string, unknown> | undefined)?.sourceRunId === runId) ?? null;
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { run: run!, wake, decision: decision!, finalization: finalization!, issueId, runId };
  }

  it("names the lost Runner, its tool call and the one-batch advice in the failed turn and the continuation", async () => {
    const { run, wake, decision, issueId } = await failedTurn({ loss: "mid_tool_call", toolCalls: ["vitest"] });
    expect(decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
    expect(run.error).toContain("runner was lost in the middle of the previous turn's tool call \"vitest\"");
    expect(run.error).toContain("Run heavy work one batch at a time");
    expect(run.errorCode).toBe("native_run_failed");
    expect(wake).not.toBeNull();
    const context = (wake!.payload as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>;
    expect(context.nativeStatusRetry).toMatchObject({ cause: "native_run_failed", summary: run.error });
    const prompt = renderPaperclipWakePrompt({ ...context, reason: "issue_status_changed",
      issue: { id: issueId, identifier: "RUN-1", title: "Run the heavy checks", status: "in_progress" } });
    expect(prompt).toContain("The runner was lost in the middle of the previous turn's tool call \"vitest\"");
    expect(prompt).toContain("Run heavy work one batch at a time");
  }, 120_000);

  it("names several interrupted tool calls without repeating a duplicate", async () => {
    const { run } = await failedTurn({ loss: "mid_tool_call", toolCalls: ["vitest", "vitest", "rg"] });
    expect(run.error).toContain("tool calls \"vitest\", \"rg\"");
    expect(run.error).toContain("Run heavy work one batch at a time");
  }, 120_000);

  it("keeps the disk-full turn message unchanged", async () => {
    const { run, wake } = await failedTurn({ loss: "disk_full" });
    expect(run.error).toBe(NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE);
    expect(run.error).not.toContain("runner was lost");
    expect(wake).not.toBeNull();
    const context = (wake!.payload as Record<string, unknown>)._paperclipWakeContext as Record<string, unknown>;
    expect(context).toMatchObject({ nativeStatusRetry: { summary: NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE } });
  }, 120_000);

  it("adds no runner-lost note to an ordinary failed turn", async () => {
    const { run, wake } = await failedTurn();
    expect(run.error).toBe("The native run ended in a failed state without a classified provider error. Inspect the run events for the last recorded step.");
    expect(run.error).not.toContain("runner was lost");
    expect(wake).not.toBeNull();
    expect(JSON.stringify(wake!.payload)).not.toContain("runner was lost");
  }, 120_000);
});
