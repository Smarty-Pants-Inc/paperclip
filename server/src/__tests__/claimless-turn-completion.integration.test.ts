import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { reconcileNativeFinalizations } from "../services/native-runtime/native-finalization-reconciler.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A provider turn on a task can end with neither a finish nor a block. The Runner then proposes a result of its own
 * (runnerFallback) that claims the task done, citing only the agent's last message. That claim is nobody's: it must
 * never close the task, even where the task's completion policy accepts an agent's claim. An agent's own finish still
 * closes it.
 */
suite("a task turn that ends without a finish or a block", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-claimless-turn-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A low-risk task whose completion policy accepts the agent's claim, and a finished turn that proposed `result`. */
  async function turnEndedWith(result: Record<string, unknown>) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Claims", issuePrefix: `CL${companyId.slice(0, 4)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the note", status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Write the note",
        criteria: [{ id: "objective", requirement: "The note is written" }] },
      canonicalSha256: `contract-${contractId}`, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      runtimeModeReason: "persisted_before_kill_switch", nativeIssueId: issueId, nativeSessionId: runId,
      runnerInstanceId: contractId, completionContractId: contractId, completionContractSha256: `contract-${contractId}`,
      contextSnapshot: { issueId } });
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId: runId,
      completionContractId: contractId, completionContractSha256: `contract-${contractId}`, sourceInstanceId: contractId,
      controlPlaneSourceInstanceId: `control-${runId}` });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: { companyId, issueId, runId, agentId, sessionId: runId },
      sourceInstanceId: contractId });
    await port.completeRun({ result: result as never, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `result-${runId}` });
    await db.insert(workspaceOperations).values({ companyId, heartbeatRunId: runId, issueId,
      phase: "workspace_finalize", status: "succeeded" });
    await reconcileNativeFinalizations(db, [runId]);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return issue!;
  }

  /** What the Runner proposes for a turn that ended without the agent's own claim (provider_backend.rs). */
  const claimDone = (extra: Record<string, unknown>) => ({
    schema: "paperclip.run_result.v1",
    reportedWorkDisposition: "done",
    summary: "The provider turn completed.",
    completionClaim: { contractRevision: "standalone-v1", objectiveSatisfied: true,
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["provider:pi_rpc:agent-message"] }],
      remainingWork: [] },
    evidence: [{ ref: "provider:pi_rpc:agent-message" }],
    verification: [], attentionRequests: [], artifacts: [],
    ...extra,
  });

  it("does not close the task on the Runner's own fallback claim", async () => {
    const issue = await turnEndedWith(claimDone({ runnerFallback: true }));
    expect(issue.status).not.toBe("done");
  }, 60_000);

  it("control: the agent's own claim closes it under the same policy", async () => {
    const issue = await turnEndedWith(claimDone({}));
    expect(issue.status).toBe("done");
  }, 60_000);
});
