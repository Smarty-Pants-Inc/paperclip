// test-budget:allow-standalone-db: needs a seeded native finalization chain (contract, result, assessment, applied decision, workspace finalize); the claim suite seeds leases only.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults,
  statusDecisions, workAssessments, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { pendingRunCleanupRunIds } from "../services/execution-blocker.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A succeeded native run whose finalization only records an error waits for a
// new action path. For most errors its continuation is that path, so the
// continuation may start. A lost monitor wait is different: its finalization
// retry settles only while recovery's continuation is still queued and never
// started (the superseded decision), and a continuation that starts first
// restores the run's sandbox before its phase is committed and fails.
suite("a continuation of a run whose finalization records an error", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const companyId = randomUUID(), agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-monitor-wait-continuation-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Monitor", issuePrefix: "MWC" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner", adapterType: "paperclip_runner" });
  }, 60_000);

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A run that succeeded, finalized its workspace, and whose applied decision records `cause` as a finalization error. */
  async function recordedError(cause: string) {
    const issueId = randomUUID(), runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
    const assessmentId = randomUUID(), decisionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check back later", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "fixture", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: "a".repeat(64), createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", nativePhase: "retryable_failure", completionContractId: contractId,
      startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: "succeeded" } },
      canonicalSha256: "b".repeat(64) });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0,
      policyVersion: "fixture", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: 1,
      policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: cause,
      decisionJson: { effects: [{ kind: "record_finalization_error", cause, nextAction: "Re-establish a valid task action path." }] },
      decisionDigest: decisionId, applicationState: "applied", appliedAt: new Date() });
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
      status: "succeeded", finishedAt: new Date() });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", resultId,
      assessmentId, decisionId, failureCode: cause, leaseOwner: null });
    return runId;
  }

  // What the claim of a continuation of this succeeded run reads (heartbeat/queue.ts).
  const holdsContinuation = async (runId: string) =>
    (await pendingRunCleanupRunIds(db, companyId, [runId], { ignoreHeldReusableLease: true })).has(runId);

  it("holds a continuation while the run's lost monitor wait is still settling", async () => {
    expect(await holdsContinuation(await recordedError("monitor_wait_authority_lost"))).toBe(true);
  }, 60_000);

  it("still lets a continuation start for any other recorded finalization error", async () => {
    expect(await holdsContinuation(await recordedError("completion_deliverable_missing"))).toBe(false);
  }, 60_000);
});
