import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, completionContracts, createDb, environmentLeases, heartbeatRuns, issueRecoveryActions,
  issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()),
  executeNativeSession: provider.execute,
}));

import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import type { NativeResumeRefusalReason as Reason } from "./native-resume-refused-continuation.js";

// Ours (T11c, smarty-dev#22286). The 5 s resume-refused continuation starts a fresh provider session
// once after a refused resume (native-resume-refused-continuation.integration.test.ts). When the
// refusal came from a proven stale or missing checkpoint, here inside the refusals that otherwise
// continue that way, the conversation still exists, so the run stops for a person instead.
describe("native run whose saved checkpoint was refused as stale or missing", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-checkpoint-resume-stop-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Checkpoint refused", issuePrefix: "NCR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Codex agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" } });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board-user", status: "active", membershipRole: "member" });
  });
  afterAll(async () => { await temporary?.cleanup(); });

  /** A running native run whose provider attempt fails with `failure` (the same set-up as the resume-refused suite). */
  async function failRun(input: { reason: Reason; resumedFrom: string | null; failure: Error }) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the brief", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: "board-user", responsibleUserId: "board-user" });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, responsibleUserId: "board-user", invocationSource: "automation", triggerDetail: "system",
      contextSnapshot: { issueId, wakeCommentId: "original-message" } }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, providerLeaseId: "attempt-task",
      metadata: { driver: "plugin", runnerTaskResumeFrom: input.resumedFrom, runnerTaskDispatched: false, runnerTaskExecutionStopped: true,
        runnerTaskAdmissionRejection: { taskId: "attempt-task", reason: input.reason } } });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue.title, description: null, prompt: "Write the brief.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    provider.execute.mockReset().mockRejectedValue(input.failure);
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend: {
      descriptor: async () => { throw new Error("Unexpected provider call"); },
      openSession: async () => { throw new Error("Unexpected provider call"); },
    } }).catch(() => undefined);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const retries = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [updatedIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { coordinator, retries, holds, run: failed!, issue: updatedIssue! };
  }

  const runAttachRefusal = (result: Record<string, unknown>) => `PRP command run.attach failed: ${JSON.stringify({
    commandType: "run.attach", status: "failed", result: { code: "command_execution_failed", ...result } })}`;
  const piStale = "pi_startup_refused: pi_history_checkpoint_stale: session 6f1c2d4e-0b7a-4f53-9c1e-2a8d5b7e9f10's native checkpoint is older than the history store's sealed end; not resumed (pid 41)";

  it.each([
    { label: "the Pi driver's words inside a run.attach refusal", reason: "session_state_incompatible" as Reason, resumedFrom: null,
      code: "native_checkpoint_resume_refused",
      failure: () => new Error(runAttachRefusal({ classification: "provider_state_incompatible", message: piStale })) },
    { label: "a typed Pi provider failure on a run.attach refusal", reason: "session_state_incompatible" as Reason, resumedFrom: null,
      code: "native_checkpoint_resume_refused",
      failure: () => Object.assign(new Error(runAttachRefusal({ classification: "provider_state_incompatible" })), {
        providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "unknown",
          message: "pi_startup_refused: Provider request failed", retryability: "unknown", providerCode: "pi_history_checkpoint_missing" } }) },
    // A stale failover backup keeps the integrity conflict it always was.
    { label: "a stale failover backup under an admission refusal", reason: "session_state_unavailable" as Reason, resumedFrom: "prior-task",
      code: "native_event_replay_conflict",
      failure: () => new Error("runner_task_admission_rejected: session_state_unavailable", { cause: new Error(
        "native_event_replay_conflict: failover backup is behind the controller cursor (backup produced 119, controller acknowledged 1517)") }) },
  ])("stops for a person, never a fresh session, when $label", async ({ reason, resumedFrom, code, failure }) => {
    const refused = await failRun({ reason, resumedFrom, failure: failure() });
    expect(refused.retries).toHaveLength(0);
    expect(refused.coordinator).toMatchObject({ phase: "terminal_failure", failureCode: code, nextAttemptAt: null });
    expect(refused.coordinator.failureDetail).not.toHaveProperty("successorRunId");
    expect(refused.run).toMatchObject({ status: "failed", errorCode: code });
    expect(refused.issue).toMatchObject({ status: "blocked" });
    expect(refused.holds).toEqual([expect.objectContaining({ cause: code, ownerType: "board" })]);
  }, 120_000);
});
