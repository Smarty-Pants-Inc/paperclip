import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companies, companyMemberships, issueRecoveryActions, issues } from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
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
});
