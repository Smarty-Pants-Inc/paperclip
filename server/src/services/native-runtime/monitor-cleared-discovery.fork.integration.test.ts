import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issueRelations, issues, nativeRunFinalizations, nativeRunResults, statusDecisions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { buildIssueMonitorClearedPatch, normalizeIssueExecutionPolicy } from "../issue-execution-policy.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { readNativeResponsePresentationCandidates } from "./native-response-presentation-query.js";
import { nativeSha256 } from "./canonical.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The run of monitor-cleared-after-result.integration.test.ts: a person clears an agent's
// timed check after its result is saved, and the run settles as scheduled_monitor_cleared.
// Fork guard (60a4f1ba6 + upstream split candidate queries): discovery without a run id
// (task, company and startup sweeps) must find the same settled reply as the run-scoped read.
suite("a reply settled by a cleared timed check is found by every presentation discovery scope", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-monitor-cleared-discovery-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function savedMonitorWait(clearedRelativeToResultMs: number, options: { unfinishedDependency?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Monitors", issuePrefix: `C${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Bookmark", status: "in_progress", assigneeAgentId: agentId });
    if (options.unfinishedDependency) {
      // The agent linked a prerequisite that is not done yet, then waited on its own check.
      const prerequisiteId = randomUUID();
      await db.insert(issues).values({ id: prerequisiteId, companyId, title: "Prerequisite", status: "todo" });
      await db.insert(issueRelations).values({ companyId, issueId: prerequisiteId, relatedIssueId: issueId, type: "blocks" } as never);
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const monitor = { nextCheckAt: new Date(Date.now() + 8 * 60_000).toISOString(), notes: "Check the bookmark again." };
    await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId })
      .execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "schedule", monitor } });
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Saved the bookmark; checking again later.",
        completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [],
          remainingWork: [{ description: "Check the bookmark again", blocksCompletion: true }] },
        continuation: { kind: "monitor", summary: "Wait for the saved check", idempotencyKey: "wait" },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" },
    };
    const acceptedAt = new Date(Date.now() - 5_000);
    await db.update(heartbeatRuns).set({ status: "succeeded", completionContractId: contractId, finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    // The accepted result carries its real digests, as the control plane writes them.
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson, createdAt: acceptedAt });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    // The person's Clear in the task's properties: a manual clear of the saved check.
    const [scheduled] = await db.select().from(issues).where(eq(issues.id, issueId));
    await db.update(issues).set(buildIssueMonitorClearedPatch({ issue: scheduled!,
      policy: normalizeIssueExecutionPolicy(scheduled!.executionPolicy), clearReason: "manual",
      clearedAt: new Date(acceptedAt.getTime() + clearedRelativeToResultMs) })).where(eq(issues.id, issueId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { finalization: finalization!, reasons: decisions.map(decision => decision.reasonCode), task: task!, runId, companyId, issueId };
  }

  it("finds the settled reply by run, by task, by company and unscoped", async () => {
    const settled = await savedMonitorWait(560);
    expect(settled.reasons).toEqual(["scheduled_monitor_cleared"]);
    const { companyId, issueId, runId } = settled;
    for (const scope of [{ companyId, issueId, runId }, { companyId, issueId }, { companyId }, undefined]) {
      const rows = await readNativeResponsePresentationCandidates(db, scope);
      expect(rows.map(row => row.id), JSON.stringify(scope ?? "unscoped")).toContain(runId);
    }
  }, 60_000);
});
