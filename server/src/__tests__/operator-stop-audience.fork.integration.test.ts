import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companies, companyMemberships, issueRecoveryActions, issues } from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { ROUTABLE_BLOCKED_ROLLOUT_AT } from "../services/routable-blocked.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a Stop hold's card audience", () => {
  const h = createAttentionServiceHarness();

  it("routes a stopped_on_request hold's card to the person who pressed Stop, or to escalation when nobody did", async () => {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany("STP");
    const presser = randomUUID(), escalation = randomUUID();
    for (const id of [presser, escalation]) {
      await db.insert(authUsers).values({ id, name: id === presser ? "Presser" : "Escalation", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultDecisionOwnerUserId: escalation }).where(eq(companies.id, companyId));
    const stoppedIssue = await h.insertIssue({ companyId, identifier: "STP-1", title: "Stopped task", status: "blocked",
      assigneeAgentId: workerId, unblockDescriptor: { owner: "board", action: "Review the stopped run." }, blockedTransitionAt: new Date() });
    await db.update(issues).set({ createdByAgentId: workerId }).where(eq(issues.id, stoppedIssue));
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: stoppedIssue, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "execution_finalization_deadline_exceeded", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID(), stoppedOnRequestByUserId: presser },
    });
    const nobodyIssue = await h.insertIssue({ companyId, identifier: "STP-2", title: "Stopped with no presser", status: "blocked",
      assigneeAgentId: workerId, unblockDescriptor: { owner: "board", action: "Review the stopped run." }, blockedTransitionAt: new Date() });
    await db.update(issues).set({ createdByAgentId: workerId }).where(eq(issues.id, nobodyIssue));
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: nobodyIssue, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "execution_finalization_deadline_exceeded", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID() },
    });
    const cards = async (viewer: string, issueId: string) => (await attentionService(db).list(companyId, { userId: viewer, view: "mine" })).items
      .filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issueId);
    const stoppedForPresser = await cards(presser, stoppedIssue);
    expect(stoppedForPresser.length).toBeGreaterThan(0);
    for (const item of stoppedForPresser)
      expect(item.audience).toEqual({ kind: "user", userId: presser, reason: "stopped_on_request" });
    expect(await cards(escalation, stoppedIssue)).toEqual([]);
    expect(await cards(presser, nobodyIssue)).toEqual([]);
    const nobodyForEscalation = await cards(escalation, nobodyIssue);
    expect(nobodyForEscalation.length).toBeGreaterThan(0);
    for (const item of nobodyForEscalation)
      expect(item.audience).toEqual({ kind: "user", userId: escalation, reason: "escalation_owner" });
  }, 30_000);

  it("routes a later review card to its reviewer, not to the earlier person who pressed Stop", async () => {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany("REV");
    const presser = randomUUID(), reviewer = randomUUID();
    for (const id of [presser, reviewer]) {
      await db.insert(authUsers).values({ id, name: id === presser ? "Presser" : "Reviewer", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const issueId = await h.insertIssue({
      companyId, identifier: "REV-1", title: "Stopped then reviewed", status: "in_review",
      assigneeAgentId: workerId, responsibleUserId: presser,
      executionState: {
        status: "pending", currentStageId: null, currentStageIndex: null, currentStageType: "review",
        currentParticipant: { type: "user", userId: reviewer, agentId: null },
        returnAssignee: null, reviewRequest: null, completedStageIds: [],
        lastDecisionId: null, lastDecisionOutcome: null,
      },
    });
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "native_continuation_requires_reconciliation", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID(), stoppedOnRequestByUserId: presser },
    });
    const cards = async (viewer: string) => (await attentionService(db).list(companyId, { userId: viewer, view: "mine" })).items
      .filter(item => item.subject.id === issueId || item.subject.kind === "issue" && item.subject.id === issueId);
    const reviewerCards = await cards(reviewer);
    expect(reviewerCards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience }))).toContainEqual({
      sourceKind: "review", audience: { kind: "user", userId: reviewer, reason: "reviewer" },
    });
    for (const item of reviewerCards) expect(item.audience).not.toMatchObject({ reason: "stopped_on_request" });
    expect((await cards(presser)).filter(item => item.sourceKind === "review")).toEqual([]);
  }, 30_000);

  it("only routes a block to its presser when the hold's status-version receipt still matches the blocked transition", async () => {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany("STV");
    const presser = randomUUID(), escalation = randomUUID();
    for (const id of [presser, escalation]) {
      await db.insert(authUsers).values({ id, name: id === presser ? "Presser" : "Escalation", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultDecisionOwnerUserId: escalation }).where(eq(companies.id, companyId));
    const staleIssue = await h.insertIssue({ companyId, identifier: "STV-1", title: "Rewritten block", status: "blocked",
      assigneeAgentId: workerId, unblockDescriptor: { owner: "board", action: "Review the stopped run." }, blockedTransitionAt: new Date() });
    await db.update(issues).set({ createdByAgentId: workerId, statusVersion: 5 }).where(eq(issues.id, staleIssue));
    const transitionAt = new Date();
    await db.update(issues).set({ blockedTransitionAt: transitionAt }).where(eq(issues.id, staleIssue));
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: staleIssue, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "execution_finalization_deadline_exceeded", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID(), stoppedOnRequestByUserId: presser,
        stoppedOnRequestBlockerKey: `blocked-owner:${staleIssue}:${transitionAt.toISOString()}`,
        nativeFailureBlock: { runId: randomUUID(), statusVersion: 4 } },
    });
    const matchingIssue = await h.insertIssue({ companyId, identifier: "STV-2", title: "Owned block", status: "blocked",
      assigneeAgentId: workerId, unblockDescriptor: { owner: "board", action: "Review the stopped run." }, blockedTransitionAt: new Date() });
    await db.update(issues).set({ createdByAgentId: workerId, statusVersion: 5 }).where(eq(issues.id, matchingIssue));
    const matchingTransitionAt = new Date();
    await db.update(issues).set({ blockedTransitionAt: matchingTransitionAt }).where(eq(issues.id, matchingIssue));
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: matchingIssue, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "execution_finalization_deadline_exceeded", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID(), stoppedOnRequestByUserId: presser,
        stoppedOnRequestBlockerKey: `blocked-owner:${matchingIssue}:${matchingTransitionAt.toISOString()}`,
        nativeFailureBlock: { runId: randomUUID(), statusVersion: 5 } },
    });
    const cards = async (viewer: string, issueId: string) => (await attentionService(db).list(companyId, { userId: viewer, view: "mine" })).items
      .filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issueId);
    expect(await cards(presser, staleIssue)).toEqual([]);
    for (const item of await cards(escalation, staleIssue))
      expect(item.audience).toEqual({ kind: "user", userId: escalation, reason: "escalation_owner" });
    for (const item of await cards(presser, matchingIssue))
      expect(item.audience).toEqual({ kind: "user", userId: presser, reason: "stopped_on_request" });
  }, 30_000);

  it("gives a descriptor-less pre-rollout terminal blocker card the stopped_on_request audience", async () => {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany("TML");
    const presser = randomUUID();
    await db.insert(authUsers).values({ id: presser, name: "Presser", email: `${presser}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: presser, status: "active", membershipRole: "owner" });
    const transitionAt = new Date(ROUTABLE_BLOCKED_ROLLOUT_AT.getTime() - 1);
    const issueId = await h.insertIssue({ companyId, identifier: "TML-1", title: "Old blocked task", status: "blocked",
      assigneeAgentId: workerId, blockedTransitionAt: transitionAt });
    await db.update(issues).set({ createdByAgentId: workerId, statusVersion: 7 }).where(eq(issues.id, issueId));
    await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
      ownerType: "board", cause: "execution_finalization_deadline_exceeded", fingerprint: `stop:${randomUUID()}`,
      nextAction: "Review the stopped run.", resolutionNote: "stopped_on_request",
      evidence: { runId: randomUUID(), stoppedOnRequestByUserId: presser,
        stoppedOnRequestBlockerKey: `blocked-owner:${issueId}:${transitionAt.toISOString()}`,
        nativeFailureBlock: { runId: randomUUID(), statusVersion: 7 } },
    });
    const cards = (await attentionService(db).list(companyId, { userId: presser, view: "mine" })).items
      .filter(item => item.sourceKind === "blocker_attention" && item.subject.id === issueId);
    expect(cards.length).toBeGreaterThan(0);
    for (const item of cards)
      expect(item.audience).toEqual({ kind: "user", userId: presser, reason: "stopped_on_request" });
  }, 30_000);
});
