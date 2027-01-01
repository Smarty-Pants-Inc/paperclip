import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, companyMemberships, heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { attentionRetentionService } from "../services/attention-retention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("pending starts in blocker attention", () => {
  const h = createAttentionServiceHarness();

  async function board(prefix: string) {
    const { companyId, workerId, reviewerId } = await h.seedCompany(prefix);
    const userId = `owner-${prefix}`;
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.companyId, companyId));
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "admin" });
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
      next();
    });
    app.use("/api", attentionRoutes(h.db), errorHandler);
    const api = `/api/companies/${companyId}/attention`;
    async function inbox() {
      const list = await request(app).get(api + "?view=mine&all=true").expect(200);
      const count = await request(app).get(api + "/summary").expect(200);
      return { subjects: list.body.items.map((item: { subject: { id: string } }) => item.subject.id),
        count: count.body.totalCount };
    }
    async function check(issueId: string, subject: string | null) {
      expect.soft(await inbox()).toEqual(subject ? { subjects: [subject], count: 1 } : { subjects: [], count: 0 });
      const retention = await attentionRetentionService(h.db).load({ companyId, sourceKind: "blocker_attention" });
      expect.soft(retention.rows?.map(row => row.sourceId)).toEqual(subject ? [subject] : []);
      const rows = await issueService(h.db).list(companyId, { status: "blocked" });
      expect.soft(rows.find(row => row.id === issueId)).toMatchObject({
        blockerAttention: { state: subject ? "needs_attention" : "covered", blockingTreeLive: !subject },
      });
    }
    return { app, api, companyId, workerId, reviewerId, inbox, check };
  }

  it("keeps a resolved dependency covered during the dispatch claim before a run exists", async () => {
    const { companyId, workerId, check, api } = await board("READY");
    const other = await board("OTHER");
    const issueId = await h.insertIssue({ companyId, identifier: "READY-1", title: "Continue", status: "blocked", assigneeAgentId: workerId });
    const done = await h.insertIssue({ companyId, identifier: "READY-2", title: "Finished", status: "done" });
    await h.db.insert(issueRelations).values({ companyId, issueId: done, relatedIssueId: issueId, type: "blocks" });
    await check(issueId, issueId);
    const requestId = await h.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof h.db, companyId, agentId: workerId, issueId,
      reason: "issue_blockers_resolved", idempotencyKey: `issue_blockers_resolved:${issueId}:${done}`,
      payload: { resolvedBlockerIssueId: done } }));
    await check(issueId, null);
    await h.db.update(agents).set({ status: "paused" }).where(eq(agents.id, workerId));
    await check(issueId, issueId);
    await h.db.update(agents).set({ status: "idle" }).where(eq(agents.id, workerId));
    const wake = eq(agentWakeupRequests.id, requestId);
    await h.db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(wake);
    const deadlines: number[] = [];
    await heartbeatService(h.db).dispatchPendingNativeStatusWakeups({ companyId, requestId,
      onDeferredDeadline: at => deadlines.push(at) });
    expect(deadlines).toHaveLength(1);
    await check(issueId, null);
    await h.db.update(agents).set({ status: "paused" }).where(eq(agents.id, workerId));
    await check(issueId, issueId);
    await h.db.update(agents).set({ status: "idle" }).where(eq(agents.id, workerId));
    await h.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(wake);
    await check(issueId, issueId);
    expect(await other.inbox()).toEqual({ subjects: [], count: 0 });
    await request(other.app).get(api).expect(403);
    await request(other.app).get(api + "/summary").expect(403);
  });

  it("follows the next queued turn or booked retry through a dependent, not a cancelled or overdue turn", async () => {
    const { companyId, workerId, reviewerId, check } = await board("NEXT");
    const parent = await h.insertIssue({ companyId, identifier: "NEXT-1", title: "Wait", status: "blocked" });
    const issueId = await h.insertIssue({ companyId, identifier: "NEXT-2", title: "Continue", status: "todo", assigneeAgentId: workerId });
    await h.db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: parent, type: "blocks" });
    const [claim] = await h.db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, source: "automation", reason: "issue_status_changed", status: "claimed",
      requestedByActorType: "system", requestedByActorId: "native-status-committer", claimedAt: new Date(),
      payload: { issueId, continuationKind: "same_agent" },
    }).returning();
    await check(parent, null);
    await h.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.id, claim!.id));
    const turn = { companyId, agentId: workerId, issueId, scopeKind: "issue" as const, contextSnapshot: { issueId } };
    const [previous] = await h.db.insert(heartbeatRuns).values({ ...turn, status: "failed", finishedAt: new Date() }).returning();
    await check(parent, issueId);
    const [next] = await h.db.insert(heartbeatRuns).values({ ...turn, status: "scheduled_retry", retryOfRunId: previous!.id,
      scheduledRetryAt: new Date(Date.now() + 60_000) }).returning();
    const retry = eq(heartbeatRuns.id, next!.id);
    await check(parent, null);
    await h.db.update(heartbeatRuns).set({ agentId: reviewerId }).where(retry);
    await check(parent, issueId);
    await h.db.update(heartbeatRuns).set({ agentId: workerId, resultJson: { startupCancellation: {} } }).where(retry);
    await check(parent, issueId);
    await h.db.update(heartbeatRuns).set({ resultJson: null }).where(retry);
    await h.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1) }).where(retry);
    await check(parent, issueId);
    await h.db.update(heartbeatRuns).set({ scheduledRetryAt: null }).where(retry);
    await check(parent, issueId);
    await h.db.update(heartbeatRuns).set({ status: "queued" }).where(retry);
    await check(parent, null);
    await h.db.update(agents).set({ reportsTo: reviewerId }).where(eq(agents.id, workerId));
    await h.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, reviewerId));
    await check(parent, issueId);
    await h.db.update(agents).set({ reportsTo: null }).where(eq(agents.id, workerId));
    await h.db.update(heartbeatRuns).set({ status: "cancelled" }).where(retry);
    await check(parent, issueId);
  });

  it.each(["board", "user"])("keeps a direct %s block visible during a queued turn", async owner => {
    const { companyId, workerId, inbox, app, api } = await board("HOLD");
    const issueId = await h.insertIssue({ companyId, identifier: "HOLD-1", title: "Wait for sign-off", status: "blocked",
      assigneeAgentId: workerId, blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: owner === "board" ? "board" : { userId: "owner-HOLD" }, action: "Sign off" } });
    await h.db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId, scopeKind: "issue", status: "queued" });
    expect(await inbox()).toEqual({ subjects: [issueId], count: 1 });
    const { body } = await request(app).get(api + "?view=mine&all=true").expect(200);
    expect(body.items[0].dedupKey).toMatch(/^blocked-owner:/);
  });

  it.each(["backlog", "cancelled"])("does not mistake a dormant monitor for a start behind a %s dependency", async status => {
    const { companyId, workerId, reviewerId, check } = await board("CHECK");
    const other = await board("OTHER");
    const issueId = await h.insertIssue({ companyId, identifier: "CHECK-1", title: "Wait", status: "blocked", assigneeAgentId: workerId });
    const later = await h.insertIssue({ companyId, identifier: "CHECK-2", title: "Later", status, assigneeAgentId: reviewerId });
    await h.db.insert(issueRelations).values({ companyId, issueId: later, relatedIssueId: issueId, type: "blocks" });
    const at = new Date(Date.now() + 60_000);
    await h.db.update(issues).set({ monitorNextCheckAt: at, monitorScheduledBy: "assignee",
      executionPolicy: { monitor: { nextCheckAt: at.toISOString(), notes: "Check again", scheduledBy: "assignee" } } })
      .where(eq(issues.id, issueId));
    // Automatic checks only run on work in progress or in review, not on blocked tasks.
    await check(issueId, later);
    expect(await other.inbox()).toEqual({ subjects: [], count: 0 });
    expect(await heartbeatService(h.db).tickIssueMonitors(at)).toMatchObject({ checked: 0, triggered: 0 });
    await h.db.update(issues).set({ monitorNextCheckAt: null, executionPolicy: null }).where(eq(issues.id, issueId));
    await check(issueId, later);
  });
});
