import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentTaskSessions, agents, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()),
  executeNativeSession: provider.execute,
}));

vi.mock("../../runtime-api.js", async importOriginal => ({ ...(await importOriginal<typeof import("../../runtime-api.js")>()),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100" }));

vi.mock("./native-codex-runner.js", async importOriginal => ({ ...(await importOriginal<typeof import("./native-codex-runner.js")>()),
  resolveRemotePaperclipRunnerBinary: async () => process.execPath, resolvePaperclipRunnerBinaryAsync: async () => process.execPath,
  verifiedBundledRemoteRunnerBinary: async () => process.execPath }));

import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

describe("a host launch step that fails before the provider opens", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-host-step-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Host step", issuePrefix: "HST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model" } });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board-user", status: "active", membershipRole: "member" });
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function failStart(input: { requireSameSession: boolean; error: Error; keptCrash?: boolean }) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the brief", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: "board-user", responsibleUserId: "board-user" });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID();
    const sourceRunId = input.keptCrash ? randomUUID() : null;
    if (sourceRunId) {
      await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "failed", runtimeMode: "native",
        nativeIssueId: issueId, responsibleUserId: "board-user", invocationSource: "automation", triggerDetail: "system",
        contextSnapshot: { issueId, taskId: issueId }, driverKind: "pi_rpc", errorCode: "native_provider_process_crashed" });
    }
    const recoveryActionId = input.keptCrash ? randomUUID() : null;
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, responsibleUserId: "board-user", invocationSource: "automation", triggerDetail: "system",
      ...(sourceRunId ? { retryOfRunId: sourceRunId } : {}),
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: "original-message",
        requireSameSession: input.requireSameSession,
        ...(recoveryActionId ? { recoveryActionId } : {}) }, scheduledRetryAttempt: 0 }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const driverSessionId = input.keptCrash ? `pi-driver-${randomUUID()}` : native.normalizedSessionId;
    const providerSessionId = input.keptCrash ? `pi-provider-${randomUUID()}` : null;
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "example/model" },
      task: { identifier: issueId, title: issue.title, description: null, prompt: "Write the brief.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    const checkpoint = input.keptCrash ? {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: driverSessionId, providerSessionId,
      providerRecoveryPolicy: "same_session_only",
      identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
      semanticResult: null, terminal: null, activeTurnId: null, terminalTurns: [], pendingRuntimeRequests: [],
    } : null;
    await db.update(heartbeatRuns).set({
      driverKind: "pi_rpc", nativeSessionId: native.normalizedSessionId,
      runnerProfileJson: { nativeExecutionInput: execution, ...(checkpoint ? { sessionCheckpoint: checkpoint } : {}) },
    }).where(eq(heartbeatRuns.id, runId));
    if (sourceRunId && checkpoint && recoveryActionId) {
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: { sessionId: native.normalizedSessionId }, sessionDisplayId: native.normalizedSessionId,
        lastRunId: sourceRunId });
      await db.insert(issueRecoveryActions).values({ id: recoveryActionId, companyId, sourceIssueId: issueId,
        kind: "active_run_watchdog", status: "resolved", ownerType: "system", returnOwnerAgentId: agentId,
        cause: "native_provider_process_crashed", fingerprint: `kept:${recoveryActionId}`, outcome: "restored",
        nextAction: "Resume the saved conversation.", resolvedAt: new Date(),
        evidence: { runId: sourceRunId, continuationRunId: runId, continuationDelivery: "delivered",
          crashSession: { nativeSessionId: native.normalizedSessionId, sessionId: driverSessionId, providerSessionId },
          freshContinuation: { sourceRunId, session: "kept", failureCode: "native_provider_process_crashed" } } });
    }
    provider.execute.mockReset().mockRejectedValue(input.error);
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend: {
      descriptor: async () => { throw new Error("Unexpected provider call"); },
      openSession: async () => { throw new Error("Unexpected provider call"); },
    } }).catch(() => undefined);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [updatedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const holds = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .filter(hold => hold.id !== recoveryActionId);
    const [updatedIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { issueId, runId, coordinator, run: updatedRun, holds, issue: updatedIssue!, execution, runnerInstanceId: native.runnerInstanceId };
  }

  it("keeps a same-session host-step failure as an interrupted start, not a refused checkpoint", async () => {
    const failed = await failStart({ requireSameSession: true, keptCrash: true,
      error: new Error("runner_remote_authority_archive_failed") });
    expect(failed.coordinator).toMatchObject({ phase: "retryable_failure", failureCode: "native_session_interrupted",
      nextAttemptAt: expect.any(Date),
      failureDetail: expect.objectContaining({ message: "runner_remote_authority_archive_failed",
        recoveryMode: "exact_checkpoint_resume", recoveryCause: "native_session_interrupted" }) });
    expect(failed.run).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
    expect(failed.holds).toContainEqual(expect.objectContaining({ ownerType: "agent", cause: "native_session_interrupted",
      status: "active", wakePolicy: expect.objectContaining({ kind: "resume_native_run", runId: failed.runId }) }));
    expect(failed.holds).not.toContainEqual(expect.objectContaining({ ownerType: "board" }));
    expect(failed.issue.status).toBe("in_progress");
    // The bounded same-session retry repeats the same run; when it repeats to the budget, the board gets it once.
    let latest = failed;
    for (let retry = 0; retry < 2; retry += 1) {
      await db.update(heartbeatRuns).set({ status: "running", error: null, errorCode: null }).where(eq(heartbeatRuns.id, failed.runId));
      await executePaperclipNativeSession({ db, execution: failed.execution, runnerInstanceId: failed.runnerInstanceId, backend: {
        descriptor: async () => { throw new Error("Unexpected provider call"); },
        openSession: async () => { throw new Error("Unexpected provider call"); },
      } }).catch(() => undefined);
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed.runId));
      const holds = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, failed.issueId)))
        .filter(hold => !String(hold.fingerprint).startsWith("kept:"));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, failed.runId));
      const [issue] = await db.select().from(issues).where(eq(issues.id, failed.issueId));
      latest = { ...failed, coordinator: coordinator!, run: run!, holds, issue: issue! };
    }
    expect(latest.coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_session_retry_exhausted" });
    expect(latest.holds).toContainEqual(expect.objectContaining({ ownerType: "board", cause: "native_session_retry_exhausted" }));
    expect(latest.issue.status).toBe("blocked");
    expect(latest.holds).not.toContainEqual(expect.objectContaining({ cause: "native_checkpoint_resume_refused" }));
  }, 120_000);

  it("still files an actual Pi checkpoint refusal as native_checkpoint_resume_refused on the board", async () => {
    for (const reason of ["pi_history_checkpoint_stale", "pi_history_checkpoint_missing"] as const) {
      const message = `${reason}: session thread-1 history is behind its checkpoint`;
      const error = Object.assign(new Error(message), { providerFailure: {
        schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "unknown",
        retryability: "unknown", message, providerCode: reason } });
      const failed = await failStart({ requireSameSession: true, keptCrash: true, error });
      expect(failed.coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_checkpoint_resume_refused" });
      expect(failed.run).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(failed.holds).toContainEqual(expect.objectContaining({ ownerType: "board", cause: "native_checkpoint_resume_refused" }));
    }
  }, 120_000);

  it("keeps the non-same-session path unchanged", async () => {
    const failed = await failStart({ requireSameSession: false,
      error: new Error("runner_remote_authority_archive_failed") });
    expect(failed.coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_session_interrupted" });
    expect(failed.holds).toContainEqual(expect.objectContaining({ ownerType: "system", cause: "native_session_interrupted" }));
  }, 120_000);
});
