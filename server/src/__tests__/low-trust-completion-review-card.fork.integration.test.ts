// The company's only user created the task. Creation is not a request to review it.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueApprovals,
  issueComments,
  issueRelations,
  issueThreadInteractions,
  issueWorkProducts,
  issues,
  statusDecisionEffects,
  statusDecisions,
  workspaceOperations,
} from "@paperclipai/db";
import type { PrpStructuredRunResult, PrpTerminalState } from "@paperclipai/paperclip-runner";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { extractAgentMentionIds, extractUserMentionIds } from "@paperclipai/shared";
import { attentionService } from "../services/attention.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("low-trust completion report review card", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("low-trust-review-card-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function fixture(options: {
    lowTrust: boolean;
    responsibleUserId: "board" | null;
  }) {
    const companyId = randomUUID();
    const boardUserId = `board-${randomUUID()}`;
    const issuePrefix = `LT${companyId.replaceAll("-", "").slice(0, 8).toUpperCase()}`;
    const agentId = randomUUID();
    const issueId = randomUUID();
    const contractId = randomUUID();
    const contractRevision = "completion-review-v1";
    const now = new Date();

    await db.insert(authUsers).values({
      id: boardUserId,
      name: "Board user",
      email: `${boardUserId}@example.test`,
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Low-trust review card",
      issuePrefix,
      issueCounter: 1,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: boardUserId,
      membershipRole: "owner",
      status: "active",
    });
    const contained = {
      trustPreset: "low_trust_review",
      authorizationPolicy: {
        trustPreset: "low_trust_review",
        trustBoundary: { mode: "low_trust_review", companyId, issueIds: [issueId] },
      },
    };
    const containWorker = (canAssignTasksToHumans = true) => db.update(agents).set({
      permissions: { ...contained, interactions: { canAssignTasksToHumans } },
    }).where(eq(agents.id, agentId));
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: options.lowTrust ? "Low-trust worker" : "Trusted worker",
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: {},
      permissions: options.lowTrust ? contained : {},
    });
    const responsibleUserId = options.responsibleUserId === "board" ? boardUserId : null;
    await db.insert(issues).values({
      id: issueId,
      companyId,
      issueNumber: 1,
      identifier: `${issuePrefix}-1`,
      title: "Prepare the quarterly report",
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
      // The task has one visible company user (the board account); it names no
      // responsible person unless the fixture explicitly does.
      responsibleUserId,
      createdByUserId: boardUserId,
    });
    const contractSha256 = `contract-${contractId}`;
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId,
      revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "phase6-v1",
      risk: "low",
      completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: contractRevision,
        objective: "Prepare the quarterly report",
        criteria: [{ id: "objective", requirement: "Deliver the quarterly report" }],
      },
      canonicalSha256: contractSha256,
      createdByActorType: "system",
      createdByActorId: "test",
    });

    type Report = {
      requestReview: boolean; summary?: string; question?: string; reviewer?: string; wakeId?: string;
      needsReview?: boolean; yield?: boolean; containedRun?: boolean;
    };
    const report = (input: Report): PrpStructuredRunResult => ({
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: input.yield ? "yielded" : input.needsReview ? "needs_review" : "done",
      ...(input.yield ? { continuation: { kind: "response_wake" as const, summary: "Wait for feedback.", idempotencyKey: "wait" } } : {}),
      summary: input.summary ?? "Prepared the quarterly report.",
      completionClaim: {
        contractRevision,
        objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }],
        remainingWork: [],
      },
      evidence: [],
      verification: [],
      attentionRequests: [
        ...(input.requestReview ? [{ kind: "review" as const, summary: input.question ?? "Please review the finished report.", ownerClass: "human" as const }] : []),
        ...(input.reviewer ? [{ kind: "review" as const, summary: "Check the totals.", ownerClass: "agent" as const, targetAgentId: input.reviewer }] : []),
      ],
      artifacts: [],
    });

    const finishWithReport = async (input: Report) => {
      const runId = randomUUID();
      const result = report(input);
      const terminal: PrpTerminalState = {
        ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
        reportedWorkDisposition: result.reportedWorkDisposition,
      };
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        status: "running",
        runtimeMode: "native",
        nativeIssueId: issueId,
        nativeSessionId: runId,
        wakeupRequestId: input.wakeId,
        runnerInstanceId: contractId,
        completionContractId: contractId,
        completionContractSha256: contractSha256,
        contextSnapshot: { issueId, ...(input.containedRun ? { executionPolicy: contained } : {}) },
      });
      const port = new PaperclipControlPlanePort(db, {
        companyId,
        issueId,
        runId,
        agentId,
        sessionId: runId,
        completionContractId: contractId,
        completionContractSha256: contractSha256,
        sourceInstanceId: contractId,
        controlPlaneSourceInstanceId: `control-${runId}`,
      });
      await port.openRun({
        ...CONTROL_PLANE_CONFORMANCE_OPEN,
        identity: { companyId, issueId, runId, agentId, sessionId: runId },
        sourceInstanceId: contractId,
      });
      await port.completeRun({ result, terminal, callerResultId: `result-${runId}` });
      await db.insert(workspaceOperations).values({
        companyId,
        heartbeatRunId: runId,
        issueId,
        phase: "workspace_finalize",
        status: "succeeded",
        exitCode: 0,
        cwd: process.cwd(),
        finishedAt: new Date(),
      });
      const finalized = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      return { runId, finalized };
    };

    const cards = () => db
      .select()
      .from(issueThreadInteractions)
      .where(and(
        eq(issueThreadInteractions.companyId, companyId),
        eq(issueThreadInteractions.issueId, issueId),
      ));
    const issue = () => db
      .select()
      .from(issues)
      .where(eq(issues.id, issueId))
      .then(rows => rows[0]!);

    const comments = (runId: string) => db.select().from(issueComments).where(and(
      eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId),
    ));
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    return { companyId, boardUserId, agentId, issueId, cards, issue, comments, wakes, finishWithReport, containWorker };
  }

  it("does not raise a human-only attention card addressed to the sole board user when the task names no responsible person", async () => {
    const f = await fixture({ lowTrust: true, responsibleUserId: null });
    const { runId } = await f.finishWithReport({ requestReview: true, summary: "Prepared the report. TOKEN=a1" });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const attentionCards = (await f.cards()).filter(card =>
      card.kind === "request_confirmation" &&
      card.effectiveResolverPolicy === "human_only" &&
      (card.idempotencyKey ?? "").includes(":attention-"));
    expect(attentionCards).toEqual([]);
    expect(await f.cards()).toEqual([]);
    expect((await f.issue()).status).toBe("in_progress");
    const comments = await f.comments(runId);
    expect(comments).toEqual([expect.objectContaining({ authorAgentId: f.agentId,
      sourceTrust: expect.objectContaining({ disposition: "quarantined", sourceRunId: runId }) })]);
    expect(comments[0]!.body).toContain("Prepared the report.");
    expect(comments[0]!.body).not.toContain("TOKEN=a1");
    expect(comments[0]!.body).toContain("Please review the finished report.");
    expect(await db.select().from(statusDecisionEffects).where(and(eq(statusDecisionEffects.issueId, f.issueId),
      eq(statusDecisionEffects.effectKind, "bind_reviewer")))).toEqual([]);
    const wakes = await f.wakes();
    expect(wakes).toMatchObject([{ agentId: f.agentId, payload: { continuationIdempotencyKey: "native-completion-incomplete" } }]);
    const retry = await f.finishWithReport({ requestReview: true, wakeId: wakes[0]!.id });
    expect(retry.finalized).toMatchObject({ phase: "retryable_failure" });
    expect(await f.wakes()).toHaveLength(1);
    expect(await f.cards()).toEqual([]);
  });

  it("does not re-ask a person reviewer on resubmission without a new human ask", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    await f.finishWithReport({ requestReview: true });
    const firstRound = (await f.cards()).filter(card =>
      card.kind === "request_confirmation" &&
      (card.idempotencyKey ?? "").includes(":attention-"));
    expect(firstRound).toHaveLength(1);
    expect(firstRound[0]).toMatchObject({
      effectiveResolverPolicy: "human_only",
      addresseeAgentId: null,
      addresseeUserId: f.boardUserId,
    });

    // A fully bound old round predates containment of the same worker.
    await f.containWorker();
    const { runId } = await f.finishWithReport({ requestReview: false, summary: "Revised the report after review." });

    const resubmitPersonAsks = (await f.cards()).filter(card =>
      card.kind === "request_confirmation" &&
      (card.idempotencyKey ?? "").includes(":resubmit:") &&
      card.addresseeAgentId === null);
    expect(resubmitPersonAsks).toEqual([]);
    expect(await f.cards()).toMatchObject([{ id: firstRound[0]!.id, status: "cancelled", resolvedByRunId: runId }]);
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toMatchObject([{ reasonCode: "completion_evidence_incomplete", toStatus: "in_progress" }]);
    expect(await f.wakes()).toMatchObject([{ agentId: f.agentId, payload: { continuationIdempotencyKey: "native-completion-incomplete" } }]);
    expect(await f.issue()).toMatchObject({ status: "in_progress" });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))
      .toMatchObject([{ resultJson: { authoritativeDecision: "in_progress", finalizationReasonCode: "completion_evidence_incomplete" } }]);
  });

  it.each(["archived", "local board", "assignment denied"])("keeps the contained completion as a comment with %s", async reason => {
    const f = await fixture({ lowTrust: true, responsibleUserId: "board" });
    if (reason === "archived") await db.update(companyMemberships).set({ status: "inactive" }).where(eq(companyMemberships.companyId, f.companyId));
    if (reason === "local board") await db.update(issues).set({ responsibleUserId: "local-board" }).where(eq(issues.id, f.issueId));
    if (reason === "assignment denied") await f.containWorker(false);
    const { runId } = await f.finishWithReport({ requestReview: true });
    expect(await f.cards()).toEqual([]);
    expect(await f.comments(runId)).toMatchObject([{ authorAgentId: f.agentId, body: expect.stringContaining("Please review") }]);
    expect((await f.issue()).status).toBe("in_progress");
  });

  it.each([true, false])("never makes the creator the default reviewer for needs_review (contained: %s)", async lowTrust => {
    const f = await fixture({ lowTrust, responsibleUserId: null });
    const { runId } = await f.finishWithReport({ requestReview: true, needsReview: true });
    if (lowTrust) {
      expect(await f.cards()).toEqual([]);
      expect(await f.comments(runId)).toMatchObject([{ authorAgentId: f.agentId, body: expect.stringContaining("Please review") }]);
      expect((await f.issue()).status).toBe("in_progress");
    } else {
      expect(await f.cards()).toMatchObject([{ status: "pending", addresseeUserId: null, addresseeAgentId: null }]);
      expect(await f.comments(runId)).toEqual([]);
      expect((await f.issue()).status).toBe("in_review");
    }
  });

  it("honors the run's retained boundary even when the agent is now trusted", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: null });
    const { runId } = await f.finishWithReport({ requestReview: true, containedRun: true });
    expect(await f.cards()).toEqual([]);
    expect(await f.comments(runId)).toMatchObject([{ sourceTrust: { disposition: "quarantined", sourceRunId: runId } }]);
  });

  it.each(["unavailable", "forbidden"])("does not reroute a trusted worker's %s named request to the pool", async reason => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    if (reason === "unavailable") await db.update(companyMemberships).set({ status: "inactive" }).where(eq(companyMemberships.companyId, f.companyId));
    else await db.update(agents).set({ permissions: { interactions: { canAssignTasksToHumans: false } } }).where(eq(agents.id, f.agentId));
    const { runId, finalized } = await f.finishWithReport({ requestReview: true });
    expect(finalized).toMatchObject(reason === "forbidden"
      ? { phase: "terminal_failure", failureCode: "agent_interaction_denied" }
      : { phase: "retryable_failure", failureCode: "side_effect_planning_failed" });
    expect(await f.cards()).toEqual([]);
    expect(await f.comments(runId)).toEqual([]);
    expect(await f.wakes()).toEqual([]);
  });

  it.each([null, "local-board"])("leaves a trusted completion in the review pool for %s", async responsibleUserId => {
    const f = await fixture({ lowTrust: false, responsibleUserId: null });
    await db.update(issues).set({ responsibleUserId }).where(eq(issues.id, f.issueId));
    const { runId } = await f.finishWithReport({ requestReview: true });
    expect(await f.cards()).toMatchObject([{ status: "pending", addresseeUserId: null, addresseeAgentId: null }]);
    expect(await f.comments(runId)).toEqual([]);
    expect(await f.wakes()).toEqual([]);
  });

  it("does not restore a stale person binding after the responsible person is removed", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    await f.finishWithReport({ requestReview: true });
    await f.containWorker();
    await db.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, f.issueId));
    const { runId } = await f.finishWithReport({ requestReview: true });
    expect(await f.cards()).toMatchObject([{ status: "cancelled", resolvedByRunId: runId }]);
    expect(await f.comments(runId)).toMatchObject([{ body: expect.stringContaining("Please review") }]);
    expect((await f.issue()).status).toBe("in_progress");
  });

  it("carries a trusted person's card, but a contained worker needs a fresh human ask alongside the agent", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    const reviewer = randomUUID();
    await db.insert(agents).values({ id: reviewer, companyId: f.companyId, name: "Reviewer", status: "active", adapterType: "paperclip_runner" });
    await f.finishWithReport({ requestReview: true, reviewer });
    const pending = async () => (await f.cards()).filter(card => card.status === "pending");
    const trusted = await f.finishWithReport({ requestReview: false });
    expect(await pending()).toHaveLength(2);
    expect(await pending()).toContainEqual(expect.objectContaining({ sourceRunId: trusted.runId, addresseeUserId: f.boardUserId }));
    await f.containWorker();
    const contained = await f.finishWithReport({ requestReview: false });
    expect(await pending()).toMatchObject([{ sourceRunId: contained.runId, addresseeAgentId: reviewer }]);
    expect((await f.wakes()).filter(wake => wake.status === "queued")).toMatchObject([{ agentId: reviewer, reason: "native_completion_review" }]);
    const fresh = await f.finishWithReport({ requestReview: true });
    expect(await pending()).toHaveLength(2);
    expect(await pending()).toContainEqual(expect.objectContaining({ sourceRunId: fresh.runId, addresseeUserId: f.boardUserId,
      summary: "Please review the finished report." }));
  });

  it("keeps an unchanged wait, but changing the submitted work without a new report cannot re-ask a person", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    const first = await f.finishWithReport({ requestReview: true });
    const [card] = await f.cards();
    await f.containWorker();
    await f.finishWithReport({ requestReview: false, yield: true });
    expect(await f.cards()).toEqual([card]);
    await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.issueId, createdByRunId: first.runId,
      type: "artifact", provider: "test", title: "Corrected totals", status: "completed" });
    const revised = await f.finishWithReport({ requestReview: false, yield: true });
    expect(await f.cards()).toMatchObject([{ id: card!.id, status: "cancelled", resolvedByRunId: revised.runId }]);
    expect((await f.issue()).status).toBe("in_progress");
  });

  it.each([
    { requestReview: false, creator: false, contained: false },
    { requestReview: true, creator: false, contained: false },
    { requestReview: false, creator: true, contained: false },
    { requestReview: true, creator: true, contained: false },
    { requestReview: true, creator: false, contained: true },
    { requestReview: false, creator: false, contained: true },
  ])("honors an explicit transfer: new ask $requestReview, to creator $creator, contained $contained", async scenario => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    const recipient = randomUUID();
    await db.insert(authUsers).values({ id: recipient, name: "Reviewer", email: `${recipient}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: recipient,
      membershipRole: "member", status: "active" });
    if (scenario.creator) await db.update(issues).set({ createdByUserId: recipient }).where(eq(issues.id, f.issueId));
    await f.finishWithReport({ requestReview: true });
    const [first] = await f.cards();
    await attentionService(db).transfer(f.companyId, {
      sourceKind: "issue_thread_interaction", sourceId: first!.id, toUserId: recipient,
      actor: { type: "board", userId: f.boardUserId, source: "session", companyIds: [f.companyId], isInstanceAdmin: false },
    });
    if (scenario.contained) await f.containWorker();
    const revised = await f.finishWithReport({ requestReview: scenario.requestReview, question: "Review the revised totals." });
    const pending = async () => (await f.cards()).filter(card => card.status === "pending");
    if (scenario.contained && !scenario.requestReview) {
      expect(await pending()).toEqual([]);
      expect((await f.issue()).status).toBe("in_progress");
      return;
    }
    const expected = scenario.contained ? f.boardUserId : recipient;
    const other = scenario.contained ? recipient : f.boardUserId;
    const cards = await pending();
    expect(cards).toMatchObject([{ sourceRunId: revised.runId, addresseeUserId: expected }]);
    if (scenario.requestReview) expect(cards[0]!.summary).toBe("Review the revised totals.");
    // A later round must not mistake a verified transfer back to the creator for an old default.
    if (scenario.creator) await f.finishWithReport({ requestReview: false });
    const [current] = await pending();
    const accept = (userId: string) => issueThreadInteractionService(db).acceptInteraction(
      { id: f.issueId, companyId: f.companyId, projectId: null, goalId: null, status: "in_review" }, current!.id, {}, { userId });
    expect(current!.addresseeUserId).toBe(expected);
    await expect(accept(other)).rejects.toMatchObject({ status: 403, details: { code: "interaction_addressee_mismatch" } });
    await accept(expected);
    expect((await f.issue()).status).toBe("done");
  });

  it("a creator binding with no routing change is not proof of a transfer", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    await f.finishWithReport({ requestReview: true });
    // Same saved binding as a creator fallback written before the change.
    await db.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, f.issueId));
    await f.finishWithReport({ requestReview: false });
    expect((await f.cards()).filter(row => row.status === "pending")).toMatchObject([{ addresseeUserId: null }]);
  });

  it("keeps a trusted pool claim when a new report asks the reviewer another question", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: null });
    await db.update(issues).set({ createdByUserId: null, createdByAgentId: f.agentId }).where(eq(issues.id, f.issueId));
    await f.finishWithReport({ requestReview: true });
    const [card] = await f.cards();
    await attentionService(db).claim(f.companyId, {
      sourceKind: "issue_thread_interaction", sourceId: card!.id, userId: f.boardUserId,
      actor: { type: "board", userId: f.boardUserId, source: "session", companyIds: [f.companyId], isInstanceAdmin: false },
    });
    const revised = await f.finishWithReport({ requestReview: true, question: "Check the correction." });
    expect((await f.cards()).filter(row => row.status === "pending"))
      .toMatchObject([{ sourceRunId: revised.runId, addresseeUserId: f.boardUserId, summary: "Check the correction." }]);
  });

  it("does not leave a mention or an active link in a contained fallback comment", async () => {
    const f = await fixture({ lowTrust: true, responsibleUserId: null });
    const { runId } = await f.finishWithReport({ requestReview: true,
      summary: `Totals for @everyone and [member](user://${f.boardUserId}).\n\n\`\`\`\`\n[Open](https://example.test)`,
      question: `Ask [reviewer](agent://${f.agentId}). [Details](/issues/example) <https://example.test>` });
    const comments = await f.comments(runId);
    expect(comments).toMatchObject([{ sourceTrust: { disposition: "quarantined" }, authorAgentId: f.agentId }]);
    const body = comments[0]!.body;
    expect(body).toContain("Totals for");
    expect(body).toContain("Details");
    expect(extractUserMentionIds(body)).toEqual([]);
    expect(extractAgentMentionIds(body)).toEqual([]);
    expect(body).not.toMatch(/@|:\/\/|\]\(/);
    expect(await f.cards()).toEqual([]);
  });

  it("a superseded worker cannot retire the live owner's only review", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    await f.finishWithReport({ requestReview: true });
    const [card] = await f.cards();
    expect(card?.status).toBe("pending");
    await f.containWorker();
    const [owner] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      nativeIssueId: f.issueId, runtimeMode: "native", status: "running" }).returning();
    await db.update(issues).set({ executionRunId: owner!.id }).where(eq(issues.id, f.issueId));
    await f.finishWithReport({ requestReview: false });
    expect(await f.cards()).toEqual([card]);
    expect(await f.wakes()).toEqual([]);
    expect(await f.issue()).toMatchObject({ status: "in_review", executionRunId: owner!.id });
  });

  it("retiring a person's review leaves an independent approval in charge", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    await f.finishWithReport({ requestReview: true });
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    await f.containWorker();
    const revised = await f.finishWithReport({ requestReview: false });
    expect(await f.cards()).toMatchObject([{ status: "cancelled", resolvedByRunId: revised.runId }]);
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, revised.runId)))
      .toMatchObject([{ toStatus: "in_review", decisionJson: { effects: [{ kind: "create_interaction", gate: { kind: "approval", id: approval!.id } }] } }]);
    expect(await f.wakes()).toEqual([]);
  });

  it("an unaddressed review cannot restart work behind a dependency", async () => {
    const f = await fixture({ lowTrust: true, responsibleUserId: null });
    const [blocker] = await db.insert(issues).values({ companyId: f.companyId, title: "Wait for data", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: blocker!.id, relatedIssueId: f.issueId, type: "blocks" });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    const { runId, finalized } = await f.finishWithReport({ requestReview: true, needsReview: true });
    expect(finalized).toMatchObject({ phase: "committed" });
    expect((await f.issue()).status).toBe("blocked");
    expect(await f.cards()).toEqual([]);
    expect(await f.wakes()).toEqual([]);
    expect(await f.comments(runId)).toHaveLength(1);
  });

  it("control: an ordinary trusted agent on a task with a responsible person gets its review card to that person, once", async () => {
    const f = await fixture({ lowTrust: false, responsibleUserId: "board" });
    const first = await f.finishWithReport({ requestReview: true });
    // Replaying finalization for the same run must not create a second card.
    await finalizeNativeRun({
      db,
      runId: first.runId,
      workspaceFinalizeStatus: "succeeded",
      projectRunStatus: true,
    });

    expect((await f.issue()).status).toBe("in_review");
    const attentionCards = (await f.cards()).filter(card =>
      card.kind === "request_confirmation" &&
      (card.idempotencyKey ?? "").includes(":attention-"));
    expect(attentionCards).toHaveLength(1);
    expect(attentionCards[0]).toMatchObject({
      effectiveResolverPolicy: "human_only",
      addresseeAgentId: null,
      addresseeUserId: f.boardUserId,
      status: "pending",
    });
  });
});
