import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, issueWorkProducts, nativeRunFinalizations,
  nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { classifyNativeEvidence } from "../services/native-runtime/evidence-classifier.js";
import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// New evidence on a task decides a finished turn anew only if that turn can still be satisfied by evidence. A turn whose
// own report rules that out (a check without a durable reference, a criterion it didn't claim) used to come up again for
// every server at every change of the task, was read with six more statements, and nothing came of it.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("new evidence on a task with finished turns", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-settled-evidence-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Evidence", issuePrefix: "EVD" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  type Report = { refs?: string[]; claim?: string; revision?: string; verification?: Array<Record<string, unknown>>; criteria?: Array<{ id: string }> };
  /** A finished turn that left its task in progress; its assessment is what the classifier made of its report then.
   * After it a work product of the task changed. */
  async function turn(report: (productId: string) => Report, input: { status?: "in_progress" | "blocked"; assessment?: Record<string, unknown> } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID(), productId = randomUUID();
    const at = new Date(Date.now() - 3_600_000), said = report(productId), scope = { companyId, issueId };
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(issueWorkProducts).values({ id: productId, ...scope, type: "document", provider: "test", title: "Result", status: "draft", createdAt: at, updatedAt: at });
    const contractJson = { revision: "1", objective: "Work", criteria: said.criteria ?? [{ id: "objective" }] };
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "ok", evidence: [],
      completionClaim: { contractRevision: said.revision ?? "1", objectiveSatisfied: true, remainingWork: [],
        criteria: [{ criterionId: "objective", status: said.claim ?? "satisfied", evidenceRefs: said.refs ?? [`work_product:${productId}`] }] },
      verification: said.verification ?? [{ commandOrCheck: "read it", status: "passed", artifactRef: `work_product:${productId}` }] };
    const [contract] = await db.insert(completionContracts).values({ ...scope, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson,
      canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" }).returning({ id: completionContracts.id });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, completionContractId: contract!.id, contextSnapshot: { issueId }, createdAt: at, startedAt: at, finishedAt: at });
    await db.insert(nativeRunResults).values({ id: resultId, ...scope, runId, completionContractId: contract!.id, turnId: "turn", serverFingerprint: resultId,
      canonicalSha256: resultId, schemaStatus: "accepted", resultJson: { result, terminal: { state: "succeeded" } }, createdAt: at });
    const assessed = await classifyNativeEvidence({ db, ...scope, runId, contract: contractJson, result });
    const [task] = await db.select({ version: issues.statusVersion }).from(issues).where(eq(issues.id, issueId));
    await db.insert(workAssessments).values({ id: assessmentId, ...scope, runId, contractId: contract!.id, resultId, triggerKind: "native_result",
      triggerActorCompanyId: companyId, policyVersion: "v1", priorIssueStatus: "in_progress", priorStatusVersion: task!.version,
      assessmentJson: input.assessment ?? assessed as unknown as Record<string, unknown>, inputDigest: assessmentId, createdAt: at });
    await db.insert(statusDecisions).values({ id: decisionId, ...scope, runId, assessmentId, decisionVersion: Number(task!.version) + 1, policyVersion: "v1",
      fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "completion_evidence_incomplete",
      decisionJson: { statusAction: "preserve", projectedStatusVersion: Number(task!.version) }, decisionDigest: decisionId, applicationState: "applied", appliedAt: at, createdAt: at });
    await db.insert(nativeRunFinalizations).values({ ...scope, runId, phase: "committed", resultId, assessmentId, decisionId, createdAt: at, updatedAt: at });
    await db.update(issues).set({ lastStatusDecisionId: decisionId, ...(input.status ? { status: input.status } : {}) }).where(eq(issues.id, issueId));
    const change = (status: string) => db.update(issueWorkProducts).set({ status, updatedAt: new Date() }).where(eq(issueWorkProducts.id, productId));
    return { ...scope, runId, change, came: async () => (await nativeStatusReassessmentWork(db).load(scope)).map(entry => entry.id) };
  }

  it("decides a turn anew once the work product that it named is accepted", async () => {
    const f = await turn(() => ({}));
    expect(await f.came()).toEqual([]);
    await f.change("in_review");
    expect(await f.came()).toEqual([f.runId]);
    await f.change("approved");
    const work = nativeStatusReassessmentWork(db);
    const [entry] = await work.load({ companyId, issueId: f.issueId });
    await work.check(entry!);
    const decisions = await db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, f.runId));
    expect(decisions).toHaveLength(2);
  });

  it.each<[string, (productId: string) => Report]>([
    ["a check has no durable reference", () => ({ verification: [{ commandOrCheck: "tests", status: "passed" }] })],
    ["a check did not run", id => ({ verification: [{ commandOrCheck: "tests", status: "not_run", artifactRef: `work_product:${id}` }] })],
    ["a check failed", id => ({ verification: [{ commandOrCheck: "tests", status: "failed", artifactRef: `work_product:${id}` }] })],
    ["it names no check", () => ({ verification: [] })],
    ["a criterion was not claimed", () => ({ claim: "not_satisfied" })],
    ["a criterion is missing from the report", () => ({ criteria: [{ id: "objective" }, { id: "second" }] })],
    ["a criterion names no evidence", () => ({ refs: [] })],
    ["a criterion names evidence of an unknown kind", () => ({ refs: ["document:result"] })],
    ["it answered an older contract", () => ({ revision: "0" })],
    ["the contract has no criteria", () => ({ criteria: [] })],
  ])("leaves a turn alone that no evidence can satisfy: %s", async (_name, report) => {
    const f = await turn(report);
    await f.change("approved");
    expect(await f.came()).toEqual([]);
  });

  it("leaves a turn alone that was satisfied already", async () => {
    const f = await turn(() => ({}), { assessment: { allCriteriaSatisfied: true, verificationPassed: true } });
    await f.change("approved");
    expect(await f.came()).toEqual([]);
  });

  it("still reads a turn whose assessment doesn't say", async () => {
    const f = await turn(() => ({}), { assessment: { attentionRequests: [] } });
    await f.change("approved");
    expect(await f.came()).toEqual([f.runId]);
  });

  it.each([
    ["legacy check", { verificationAssessments: [{ claimStatus: "pass" }] }],
    ["legacy criterion", { criterionAssessments: [{ claimStatus: "met" }] }],
    ["null check", { verificationAssessments: [{ claimStatus: null, evidenceRef: null }] }],
    ["null criterion", { criterionAssessments: [{ claimStatus: null }] }],
    ["partial criterion reference", { criterionAssessments: [{ evidenceRefs: [{ reasonCode: "unsupported_evidence_reference" }] }] }],
    ["partial check reference", { verificationAssessments: [{ evidenceRef: { reasonCode: "unsupported_evidence_reference" } }] }],
    ["old check shape", { verificationAssessments: { claimStatus: "failed" } }],
    ["array in place of a flag", { allCriteriaSatisfied: [true] }],
    ["array in place of a word", { verificationAssessments: [{ claimStatus: ["failed"] }] }],
  ] as const)("decides again after approval with an uncertain assessment: %s", async (_name, assessment) => {
    const f = await turn(() => ({}), { assessment });
    await f.change("approved");
    const work = nativeStatusReassessmentWork(db);
    const candidates = await work.load({ companyId, issueId: f.issueId });
    expect(candidates.map(row => row.id)).toEqual([f.runId]);
    await work.check(candidates[0]!);
    const decisions = await db.select({ status: statusDecisions.toStatus }).from(statusDecisions)
      .where(eq(statusDecisions.runId, f.runId));
    expect(decisions).toHaveLength(2);
    expect(decisions).toContainEqual({ status: "done" });
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId));
    expect(task?.status).toBe("done");
  });

  it("still reads such a turn when the task's status has changed", async () => {
    const f = await turn(() => ({ verification: [] }), { status: "blocked" });
    await f.change("approved");
    expect(await f.came()).toEqual([f.runId]);
  });
});
