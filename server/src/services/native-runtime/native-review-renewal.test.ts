import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, completionContracts, createDb, heartbeatRuns, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults, workAssessments } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { commitNativeStatusDecision } from "./status-decision-committer.js";
import { getNativeReviewAssignment } from "./native-review-participant.js";
import { NATIVE_STATUS_ARBITER_POLICY_VERSION, type NativeStatusEffect } from "./status-arbiter.js";

// Real database, the product's own committer and reviewer check. The worker's later
// in_review -> in_review decision that keeps its pending review card as the gate.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_REVIEW_RENEWAL_TEST_DATABASE_URL");
const support = external ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping native review renewal tests: ${support.reason}`);
(support.supported ? describe : describe.skip)("native completion review renewal", () => {
  let db: ReturnType<typeof createDb>, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const companyId = randomUUID(), workerId = randomUUID(), leadId = randomUUID(), secondLeadId = randomUUID(), otherWorkerId = randomUUID();
  beforeAll(async () => {
    if (!external) database = await startEmbeddedPostgresTestDatabase("native-review-renewal-");
    db = createDb(external ?? database.connectionString, { maxConnections: 6 });
    await db.insert(companies).values({ id: companyId, name: "Review renewal fixture", issuePrefix: "NRR" });
    await db.insert(agents).values([[workerId, "Worker"], [leadId, "Lead"], [secondLeadId, "Second lead"], [otherWorkerId, "Other worker"]]
      .map(([id, name]) => ({ id, companyId, name, adapterType: "paperclip_runner", status: "active" })));
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function seedRun(issueId: string, agentId: string, contractId: string) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      completionContractId: contractId, completionContractSha256: `contract-${contractId}`, contextSnapshot: { issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: `fp-${resultId}`, schemaStatus: "accepted", resultJson: {}, canonicalSha256: `sha-${resultId}` });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId, triggerKind: "native_result",
      triggerActorCompanyId: companyId, priorIssueStatus: issue.status, priorStatusVersion: issue.statusVersion,
      policyVersion: "review-renewal-test", assessmentJson: {}, inputDigest: `assessment-${assessmentId}` });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "arbitrating", resultId });
    return { runId, assessmentId, priorStatus: issue.status, priorStatusVersion: issue.statusVersion, priorDecisionId: issue.lastStatusDecisionId };
  }
  /** The worker's first run asks for review (bind_reviewer), as the arbiter's attention path does. */
  async function askForReview(owners: Array<string | null>) {
    const issueId = randomUUID(), contractId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "in_progress", workMode: "standard", assigneeAgentId: workerId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "review-renewal-test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Write the report", criteria: [] }, canonicalSha256: `contract-${contractId}`, createdByActorType: "system", createdByActorId: "test" });
    const first = await seedRun(issueId, workerId, contractId);
    const effects: NativeStatusEffect[] = owners.map((ownerAgentId, index) => ({ kind: "bind_reviewer", requestKey: `attention-${index}`,
      prompt: "Review the report", detailsMarkdown: "First report", ownerAgentId, ownerUserId: null }));
    const asked = await commitNativeStatusDecision({ db, companyId, issueId, ...first, decision: { policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION,
      statusAction: "in_review", toStatus: "in_review", reasonCode: "actionable_attention_pending", unblockDescriptor: null, effects } });
    const cards = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)).orderBy(issueThreadInteractions.id);
    return { issueId, contractId, firstRunId: first.runId, firstDecisionId: asked.decision.id, cards };
  }
  /** The worker's later run settles behind the same pending card: the arbiter's governed_gate_pending shape. */
  async function laterDecision(task: Awaited<ReturnType<typeof askForReview>>, gateId: string, agentId: string = workerId) {
    const later = await seedRun(task.issueId, agentId, task.contractId);
    const commit = () => commitNativeStatusDecision({ db, companyId, issueId: task.issueId, ...later, decision: {
      policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION, statusAction: "in_review", toStatus: "in_review", reasonCode: "governed_gate_pending",
      unblockDescriptor: null, effects: [{ kind: "create_interaction", gate: { kind: "interaction", id: gateId } },
        { kind: "notify_owner", agentId, reason: "governed_gate_pending" }] } });
    return { runId: later.runId, committed: await commit(), commit };
  }
  const reviewer = (issueId: string, agentId: string, interactionId: string, decisionId: string) => getNativeReviewAssignment(db, {
    companyId, issueId, agentId, contextSnapshot: { nativeReviewInteractionId: interactionId, nativeReviewDecisionId: decisionId } });
  const reviewWakes = (interactionId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.reason, "native_completion_review"), sql`${agentWakeupRequests.payload}->>'nativeReviewInteractionId' = ${interactionId}`));
  const cardsOf = (issueId: string) => db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));

  it("asks the lead again on a new card bound to the worker's later decision, with a new wake", async () => {
    const task = await askForReview([leadId]);
    const [old] = task.cards;
    expect(await reviewer(task.issueId, leadId, old.id, task.firstDecisionId)).not.toBeNull();
    const later = await laterDecision(task, old.id);
    expect(later.committed.replayed).toBeFalsy();
    const cards = await cardsOf(task.issueId);
    expect(cards.find(card => card.id === old.id)).toMatchObject({ status: "cancelled", result: expect.objectContaining({ outcome: "withdrawn" }) });
    const renewed = cards.filter(card => card.sourceRunId === later.runId);
    expect(renewed).toEqual([expect.objectContaining({ status: "pending", addresseeAgentId: leadId, addresseeUserId: null,
      payload: expect.objectContaining({ prompt: "Review the report", target: expect.objectContaining({ key: "native_completion_review", revisionId: later.committed.decision.id }) }) })]);
    expect(await reviewer(task.issueId, leadId, old.id, task.firstDecisionId)).toBeNull();
    expect(await reviewer(task.issueId, leadId, renewed[0].id, later.committed.decision.id)).not.toBeNull();
    expect(await reviewWakes(old.id)).toEqual([expect.objectContaining({ agentId: leadId, status: "skipped" })]);
    expect(await reviewWakes(renewed[0].id)).toEqual([expect.objectContaining({ agentId: leadId, status: "queued", runId: null })]);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey,
      `native-status:${later.committed.decision.id}:notify-owner`))).toEqual([]);
    const [issue] = await db.select().from(issues).where(eq(issues.id, task.issueId));
    expect(issue).toMatchObject({ status: "in_review", assigneeAgentId: workerId, lastStatusDecisionId: later.committed.decision.id });
    const replay = await later.commit();
    expect(replay).toMatchObject({ replayed: true, decision: { id: later.committed.decision.id } });
    expect(await cardsOf(task.issueId)).toHaveLength(2);
  }, 120_000);

  it("asks every agent reviewer of the round again, not only the named card", async () => {
    const task = await askForReview([leadId, secondLeadId]);
    const later = await laterDecision(task, task.cards[0].id);
    const cards = await cardsOf(task.issueId);
    expect(cards.filter(card => task.cards.some(old => old.id === card.id)).map(card => card.status)).toEqual(["cancelled", "cancelled"]);
    const renewed = cards.filter(card => card.sourceRunId === later.runId);
    expect(renewed.map(card => card.addresseeAgentId).sort()).toEqual([leadId, secondLeadId].sort());
    for (const card of renewed) expect(await reviewer(task.issueId, card.addresseeAgentId!, card.id, later.committed.decision.id)).not.toBeNull();
  }, 120_000);

  const stockCases: Array<[string, Array<string | null>, string]> = [
    ["a person-only card", [null], workerId],
    ["a round that includes a person-only card", [leadId, null], workerId],
    ["a reassigned task", [leadId], otherWorkerId],
  ];
  it.each(stockCases)("keeps stock behaviour for %s", async (_label, owners, laterAgentId) => {
    const task = await askForReview(owners);
    if (laterAgentId !== workerId) await db.update(issues).set({ assigneeAgentId: laterAgentId }).where(eq(issues.id, task.issueId));
    const gate = task.cards.find(card => card.addresseeAgentId) ?? task.cards[0];
    const later = await laterDecision(task, gate.id, laterAgentId);
    const cards = await cardsOf(task.issueId);
    expect(cards).toHaveLength(task.cards.length);
    expect(cards.every(card => card.status === "pending")).toBe(true);
    expect(later.committed.decision.decisionJson).toMatchObject({ effects: [expect.objectContaining({ kind: "create_interaction" }), expect.objectContaining({ kind: "notify_owner" })] });
    if (gate.addresseeAgentId) expect(await reviewer(task.issueId, gate.addresseeAgentId, gate.id, task.firstDecisionId)).toBeNull();
  }, 120_000);
});
