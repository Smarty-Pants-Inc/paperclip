// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream finalizer suites so upstream syncs merge cleanly
// A Board Pause of a live Pi turn ends it through its result: Pi answers the interrupt with "Stopped." and a
// completed turn, and the runner proposes that the work is not finished (needs_review, objective not
// satisfied, blocking remaining work) while the run still succeeds. The finalizer must keep the task where the
// Pause left it and start nothing: the Pause's Resume restarts this run.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, completionContracts, createDb, heartbeatRuns, issues, issueThreadInteractions,
  nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";

const support = await getEmbeddedPostgresTestSupport({ localOnly: true });
describe.skipIf(!support.supported)("the finalizer after a Board Pause stops a Pi turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-pause-turn-stopped-", { localOnly: true });
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  // The runner's fallback claim for a contract with one criterion.
  const claim = (finished: boolean) => ({ contractRevision: "test", objectiveSatisfied: finished,
    criteria: [{ criterionId: "objective", status: finished ? "satisfied" : "unknown",
      evidenceRefs: finished ? ["provider:pi_rpc:agent-message"] : [] }],
    remainingWork: finished ? [] : [{ description: "Review the stopped Pi run and continue the task.", blocksCompletion: true }] });
  // What the runner proposes for a turn Pi ended with its stopped marker.
  const stopped = { reportedWorkDisposition: "needs_review", completionClaim: claim(false),
    attentionRequests: [{ kind: "review", summary: "Review the stopped Pi run before continuing.", ownerClass: "human" }] };

  async function finalizePausedTurn(proposal: typeof stopped) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: `Q${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the summary", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", startedAt: new Date(), contextSnapshot: { issueId },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      resultJson: { pauseTurnStop: { requestedAt: new Date(Date.now() - 5_000).toISOString() } } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", objective: "Write the summary", criteria: [{ id: "objective", requirement: "Write the summary" }] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    const result = { result: { schema: "paperclip.run_result.v1", summary: "Stopped.", ...proposal,
      evidence: proposal.completionClaim.objectiveSatisfied ? [{ ref: "provider:pi_rpc:agent-message" }] : [],
      verification: [], artifacts: [], runnerFallback: true },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
        reportedWorkDisposition: proposal.reportedWorkDisposition } };
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), schemaStatus: "accepted", resultJson: result });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });

    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return {
      run: run!.status,
      task: issue!.status,
      wakes: (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))).length,
      cards: (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).length,
    };
  }

  it("keeps the task in progress and starts nothing when the turn is reported unfinished", async () => {
    expect(await finalizePausedTurn(stopped)).toEqual({ run: "succeeded", task: "in_progress", wakes: 0, cards: 0 });
  }, 60_000);
});
