import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts,
  createDb, heartbeatRuns, issueComments, issueRecoveryActions, issueThreadInteractions,
  issues, nativeRunResults, statusDecisions, workAssessments,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "../heartbeat/queue.js";
import { instanceSettingsService } from "../instance-settings.js";
import {
  readNativeReviewAssignmentContext,
  validateNativeReviewAssignmentFacts,
  type NativeReviewAssignmentFacts,
} from "./native-review-participant.js";

const ids = { nativeReviewInteractionId: "11111111-1111-4111-8111-111111111111", nativeReviewDecisionId: "22222222-2222-4222-8222-222222222222" };

function facts(overrides: object = {}): NativeReviewAssignmentFacts {
  const base: NativeReviewAssignmentFacts = {
    companyId: "11111111-1111-4111-8111-111111111111",
    issueId: "33333333-3333-4333-8333-333333333333",
    agentId: "55555555-5555-4555-8555-555555555555",
    issueStatus: "in_review",
    issueStatusVersion: 3,
    issueLastStatusDecisionId: ids.nativeReviewDecisionId,
    issueAssigneeAgentId: "worker-1",
    issueExecutionRunId: "review-run",
    interaction: {
      id: ids.nativeReviewInteractionId,
      companyId: "11111111-1111-4111-8111-111111111111", issueId: "33333333-3333-4333-8333-333333333333", kind: "request_confirmation" as const, status: "pending" as const,
      sourceRunId: "44444444-4444-4444-8444-444444444444", addresseeAgentId: "55555555-5555-4555-8555-555555555555", effectiveResolverPolicy: "anyone",
      resolverPolicyProvenance: "inherited", addresseeUserId: null, resolvedByAgentId: null, resolvedByRunId: null,
      payload: { version: 1, prompt: "review", target: { type: "custom", key: "native_completion_review", revisionId: ids.nativeReviewDecisionId } },
    },
    decision: { companyId: "11111111-1111-4111-8111-111111111111", issueId: "33333333-3333-4333-8333-333333333333", id: ids.nativeReviewDecisionId, runId: "44444444-4444-4444-8444-444444444444", applicationState: "applied", decisionJson: { projectedStatusVersion: 3 } },
    sourceRun: { companyId: "11111111-1111-4111-8111-111111111111", nativeIssueId: "33333333-3333-4333-8333-333333333333", id: "44444444-4444-4444-8444-444444444444", agentId: "worker-1" },
    agentInvokable: true,
    ...(overrides as Record<string, unknown>),
  };
  return Object.assign({}, base, overrides);
}

describe("native review participant", () => {
  it("requires the two distinct native context bindings", () => {
    expect(readNativeReviewAssignmentContext({ nativeReviewInteractionId: "i" })).toBeNull();
    expect(readNativeReviewAssignmentContext(ids)).toEqual(ids);
    expect(readNativeReviewAssignmentContext({ ...ids, nativeReviewDecisionId: "bad" })).toBeNull();
  });

  it("accepts an authoritative pending review", () => {
    expect(validateNativeReviewAssignmentFacts(facts())).toBe(true);
  });

  it.each([
    ["wrong company", { companyId: "other" }],
    ["wrong issue", { issueId: "other" }],
    ["wrong reviewer", { agentId: "worker-1" }],
    ["wrong revision", { interaction: { ...facts().interaction, payload: { ...(facts().interaction as any).payload, target: { type: "custom", key: "native_completion_review", revisionId: "old" } } } }],
    ["stale status", { issueStatusVersion: 2 }],
    ["changed report", { sourceRun: { ...facts().sourceRun, agentId: "other-worker" } }],
    ["self review", { sourceRun: { ...facts().sourceRun, agentId: "55555555-5555-4555-8555-555555555555" } }],
    ["non invokable", { agentInvokable: false }],
    ["uncommitted decision", { decision: { ...facts().decision, applicationState: "proposed" } }],
    ["human only", { interaction: { ...facts().interaction, effectiveResolverPolicy: "human_only" } }],
    ["governed tool action", { interaction: { ...facts().interaction, payload: { ...facts().interaction.payload, toolAction: { kind: "x" } } } }],
  ])("rejects %s", (_name, override) => {
    expect(validateNativeReviewAssignmentFacts(facts(override))).toBe(false);
  });

  it("allows only the run that resolved the review to finish a resolved card", () => {
    const base = facts({ interaction: { ...facts().interaction, status: "accepted", resolvedByAgentId: "55555555-5555-4555-8555-555555555555", resolvedByRunId: "review-run" }, issueStatus: "done" });
    expect(validateNativeReviewAssignmentFacts({ ...base, allowResolvedByRunId: "other-run" })).toBe(false);
    expect(validateNativeReviewAssignmentFacts({ ...base, allowResolvedByRunId: "review-run" })).toBe(true);
  });

  it.each([
    ["unrelated run", { id: "other-run" }],
    ["terminal run", { id: "review-run", status: "succeeded" }],
    ["wrong review binding", { id: "review-run", contextSnapshot: { ...ids, issueId: "other-issue" } }],
  ])("rejects %s as the acting reviewer run", (_name, override) => {
    const base = facts({
      actingRun: {
        id: "review-run",
        companyId: "11111111-1111-4111-8111-111111111111",
        agentId: "55555555-5555-4555-8555-555555555555",
        status: "running",
        nativeIssueId: "33333333-3333-4333-8333-333333333333",
        contextSnapshot: {
          issueId: "33333333-3333-4333-8333-333333333333",
          ...ids,
          sourceRunId: "44444444-4444-4444-8444-444444444444",
          revisionId: ids.nativeReviewDecisionId,
        },
      },
    });
    expect(validateNativeReviewAssignmentFacts({
      ...base,
      actingRun: { ...base.actingRun!, ...override },
    })).toBe(false);
    expect(validateNativeReviewAssignmentFacts(base)).toBe(true);
  });
});

// catch: C37-READ.md §2(a).3-6: a refused review has no reviewer run to recover.
const postgresSupport = await getEmbeddedPostgresTestSupport();
(postgresSupport.supported ? describe : describe.skip)("C37 native review wake refusal", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("c37-review-refusal-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "c37-owner", name: "Review owner", email: "c37@example.test",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function fixture(kind: "invalid_binding" | "paused_reviewer" | "disabled" | "crash" | "normal" = "normal") {
    const companyId = randomUUID(), workerId = randomUUID(), reviewerId = randomUUID();
    const taskWorkerId = kind === "invalid_binding" ? randomUUID() : workerId;
    const issueId = randomUUID(), sourceRunId = randomUUID(), decisionId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    const interactionId = randomUUID(), intentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Review refusal", issuePrefix: `C${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: "c37-owner" });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "c37-owner",
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker", adapterType: "codex_local", status: "idle" },
      { id: reviewerId, companyId, name: "Reviewer", adapterType: "codex_local",
        status: kind === "paused_reviewer" ? "paused" : "idle",
        runtimeConfig: { heartbeat: { wakeOnDemand: kind !== "disabled", maxConcurrentRuns: 1 } } },
      ...(kind === "invalid_binding" ? [{ id: taskWorkerId, companyId, name: "New worker", adapterType: "codex_local", status: "idle" }] : []),
    ]);
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: workerId, status: "succeeded",
      runtimeMode: "native", nativeIssueId: issueId, finishedAt: new Date() });
    await db.insert(issues).values({ id: issueId, companyId, title: "Completed work awaiting review", status: "in_review",
      statusVersion: 1, lastStatusDecisionId: decisionId, assigneeAgentId: taskWorkerId, responsibleUserId: "c37-owner" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "1",
      policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "block",
      contractJson: {}, canonicalSha256: randomUUID(), createdByActorType: "agent", createdByActorId: workerId });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, sourceRunId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: randomUUID(), schemaStatus: "valid", resultJson: {}, canonicalSha256: randomUUID() });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: sourceRunId, contractId, resultId,
      triggerKind: "test", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0,
      policyVersion: "test", assessmentJson: {}, inputDigest: randomUUID() });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: sourceRunId, assessmentId,
      decisionVersion: 1, policyVersion: "test", fromStatus: "in_progress", toStatus: "in_review", reasonCode: "completion_review",
      decisionJson: { projectedStatusVersion: 1 }, decisionDigest: randomUUID(), applicationState: "applied" });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "request_confirmation",
      status: "pending", sourceRunId, addresseeAgentId: reviewerId, continuationPolicy: "wake_assignee",
      effectiveResolverPolicy: "anyone", resolverPolicyProvenance: "inherited",
      payload: { version: 1, prompt: "Review completed work", target: { type: "custom", key: "native_completion_review", revisionId: decisionId } } });
    const context = { issueId, taskId: issueId, nativeReviewInteractionId: interactionId, nativeReviewDecisionId: decisionId, forceFreshSession: true };
    const payload = { ...context, _paperclipWakeContext: context };
    await db.insert(agentWakeupRequests).values({ id: intentId, companyId, agentId: reviewerId, source: "automation",
      triggerDetail: "system", reason: "native_completion_review", status: "queued", payload,
      idempotencyKey: `native-review:${interactionId}`, requestedByActorType: "system", requestedByActorId: "native-status-committer" });
    if (kind === "crash") await db.insert(agentWakeupRequests).values({ companyId, agentId: reviewerId, source: "automation",
      triggerDetail: "system", reason: "heartbeat.wakeOnDemand.disabled", status: "skipped", payload, finishedAt: new Date(),
      idempotencyKey: `native-review:${interactionId}`, requestedByActorType: "system", requestedByActorId: `native-status-wake-dispatch:${intentId}` });
    const dependencies = createHeartbeatQueueTestDependencies(db);
    dependencies.getAgent.mockImplementation(async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    dependencies.instanceSettings.getExperimental.mockImplementation(() => instanceSettingsService(db).getExperimental());
    // Exercise real queue admission but do not start a provider or reviewer execution.
    dependencies.getSchedulingSuppression.mockResolvedValue({ suppressed: true, reason: "task_drain" });
    const queue = createHeartbeatQueue(db, dependencies);
    const dispatch = () => queue.dispatchPendingNativeStatusWakeups({ companyId });
    return { companyId, workerId: taskWorkerId, reviewerId, issueId, sourceRunId, decisionId, interactionId, intentId, dispatch, dependencies };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;
  async function state(f: Fixture) {
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.interactionId));
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.intentId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const reviewRuns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.reviewerId)));
    return { task, card, wake, actions, notices, reviewRuns };
  }
  function noApproval(s: Awaited<ReturnType<typeof state>>, f: Fixture) {
    expect(s.card).toMatchObject({ status: "pending", result: null, resolvedAt: null, resolvedByAgentId: null,
      resolvedByUserId: null, resolvedByRunId: null });
    expect(s.task.assigneeAgentId).toBe(f.workerId);
    expect(s.task.status).not.toBe("done");
  }
  function refused(s: Awaited<ReturnType<typeof state>>, f: Fixture) {
    noApproval(s, f);
    expect(s.task).toMatchObject({ status: "blocked", statusVersion: 2 });
    expect(s.wake).toMatchObject({ status: "skipped", runId: null, payload: { nativeReviewRefusal: {
      code: "native_review_wake_refused", interactionId: f.interactionId, decisionId: f.decisionId, sourceRunId: f.sourceRunId,
      ownerUserId: "c37-owner", reason: expect.any(String),
    } } });
    expect(s.actions).toHaveLength(1);
    expect(s.actions[0]).toMatchObject({ kind: "active_run_watchdog", ownerType: "board", ownerUserId: "c37-owner",
      cause: "native_review_unresolved", returnOwnerAgentId: f.workerId, wakePolicy: null,
      evidence: { interactionId: f.interactionId, decisionId: f.decisionId, wakeupRequestId: f.intentId } });
    expect(s.notices).toHaveLength(1);
    expect(s.notices[0].body).toContain("Review owner");
    expect(s.notices[0].body).toContain("c37-owner");
    expect(s.notices[0].body).toContain((s.wake.payload!.nativeReviewRefusal as Record<string, unknown>).reason);
    expect(s.reviewRuns).toHaveLength(0);
  }

  it.each(["invalid_binding", "paused_reviewer", "disabled", "crash"] as const)("C37 cell: %s is owned, visible and never approved", async kind => {
    const f = await fixture(kind);
    await f.dispatch();
    const first = await state(f);
    refused(first, f);
    if (kind === "disabled" || kind === "crash") expect((first.wake.payload!.nativeReviewRefusal as Record<string, unknown>).reason).toContain("heartbeat.wakeOnDemand.disabled");
    // Reconstruct the same crash window twice, including simultaneous recovery readers.
    if (kind === "crash") {
      await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, f.intentId));
      await Promise.all([f.dispatch(), f.dispatch()]);
    }
    await f.dispatch();
    const repeated = await state(f);
    refused(repeated, f);
    expect(repeated.actions[0].id).toBe(first.actions[0].id);
    expect(repeated.notices[0].id).toBe(first.notices[0].id);
    expect(f.dependencies.executeRun).not.toHaveBeenCalled();
  });

  it("C37 guard: notice failure rolls back refusal, task and recovery together", async () => {
    const f = await fixture("crash");
    await db.execute(sql.raw(`CREATE FUNCTION c37_fail_notice() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'C37 notice unavailable'; END $$;
      CREATE TRIGGER c37_fail_notice BEFORE INSERT ON issue_comments FOR EACH ROW
      WHEN (NEW.issue_id = '${f.issueId}'::uuid) EXECUTE FUNCTION c37_fail_notice();`));
    try {
      await expect(f.dispatch()).rejects.toThrow("Failed query");
      const s = await state(f);
      noApproval(s, f);
      expect(s.task).toMatchObject({ status: "in_review", statusVersion: 1 });
      expect(s.wake).toMatchObject({ status: "queued", finishedAt: null });
      expect(s.wake.payload?.nativeReviewRefusal).toBeUndefined();
      expect(s.actions).toHaveLength(0);
      expect(s.notices).toHaveLength(0);
    } finally {
      await db.execute(sql.raw("DROP TRIGGER c37_fail_notice ON issue_comments; DROP FUNCTION c37_fail_notice();"));
    }
    await f.dispatch();
    refused(await state(f), f);
  });

  it("C37 cell: normal review wake remains queued, unresolved and unapproved", async () => {
    const f = await fixture();
    expect(await f.dispatch()).toMatchObject({ dispatched: 1 });
    const s = await state(f);
    noApproval(s, f);
    expect(s.task).toMatchObject({ status: "in_review", statusVersion: 1 });
    expect(s.wake).toMatchObject({ status: "coalesced", payload: { nativeReviewInteractionId: f.interactionId } });
    expect(s.wake.payload?.nativeReviewRefusal).toBeUndefined();
    expect(s.reviewRuns).toEqual([expect.objectContaining({ status: "queued", contextSnapshot: expect.objectContaining({
      nativeReviewInteractionId: f.interactionId, nativeReviewDecisionId: f.decisionId,
    }) })]);
    expect(s.actions).toHaveLength(0);
    expect(s.notices).toHaveLength(0);
  });

  it.each(["done", "cancelled", "resolved", "superseded", "retargeted", "already_admitted"] as const)(
    "C37 guard: %s is not reopened or turned into a new refusal", async kind => {
      const f = await fixture("crash");
      if (kind === "done" || kind === "cancelled") await db.update(issues).set({ status: kind }).where(eq(issues.id, f.issueId));
      if (kind === "resolved") await db.update(issueThreadInteractions).set({ status: "accepted" }).where(eq(issueThreadInteractions.id, f.interactionId));
      if (kind === "superseded") await db.update(issues).set({ statusVersion: 2, lastStatusDecisionId: randomUUID() }).where(eq(issues.id, f.issueId));
      if (kind === "retargeted") await db.update(issueThreadInteractions).set({ addresseeAgentId: f.workerId }).where(eq(issueThreadInteractions.id, f.interactionId));
      if (kind === "already_admitted") {
        const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.reviewerId, status: "queued",
          nativeIssueId: f.issueId, contextSnapshot: { nativeReviewInteractionId: f.interactionId, nativeReviewDecisionId: f.decisionId } }).returning();
        await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, f.issueId));
      }
      const before = await state(f);
      await f.dispatch(); await f.dispatch();
      const after = await state(f);
      expect(after.task).toEqual(before.task);
      expect(after.card).toEqual(before.card);
      expect(after.actions).toHaveLength(0);
      expect(after.notices).toHaveLength(0);
      expect(after.wake.payload?.nativeReviewRefusal).toBeUndefined();
    },
  );
});
