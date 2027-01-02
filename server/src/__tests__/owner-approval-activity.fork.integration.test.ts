import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships,
  heartbeatRuns, issueApprovals, issueComments, issues, runIdentityContexts, userCompanyPreferences,
} from "@paperclipai/db";
import { approvalRoutes } from "../routes/approvals.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { recordApprovalOwner } from "../services/owner-answer-record.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { statedAnswers } from "./helpers/stated-answers.fork.js";

describeEmbeddedPostgres("primary agent approval activity", () => {
  const ctx = useEmbeddedPostgres("owner-approval-activity-");
  const verbs = [
    ["approve", "approved"],
    ["reject", "rejected"],
    ["request-revision", "revision_requested"],
  ] as const;
  const decisionNote = "Review the plan.";
  const pending = {
    status: "pending", decidedAt: null, decisionNote: null, decidedByUserId: null,
    decidedByAgentId: null, decidedByRunId: null, decidedForUserId: null,
  };

  async function setup() {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Approval activity");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const agentId = randomUUID();
    const requesterId = randomUUID();
    const otherId = randomUUID();
    for (const [id, name] of [[agentId, "Primary"], [requesterId, "Requester"], [otherId, "Other primary"]] as const) {
      await db.insert(agents).values({ id, companyId, name, role: "general", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id,
        status: "active", membershipRole: "member" });
    }
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
    const routes = (who: typeof actor | Express.Request["actor"]) =>
      routeApp(db, who as typeof actor, statedAnswers, primaryConversationWriteGate, primaryAgentListingRoutes, approvalRoutes);
    const person = routes(actor);
    await request(person).put(`/api/companies/${companyId}/primary-agent/me/answers`).send({ enabled: true }).expect(200);

    // Origin A: one direct message, one claimed wake and its accepted identity. No decision grant.
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Plan", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", createdByUserId: userId });
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: userId, authorType: "user",
      clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Please respond to the plan." });
    const context = { issueId, wakeCommentId: commentId, wakeCommentIds: [commentId] };
    const runId = randomUUID();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "claimed", requestedByActorType: "user",
      requestedByActorId: userId, idempotencyKey: `conversation-comment:${commentId}`,
      payload: { issueId, commentId, _paperclipWakeContext: { ...context, source: "issue.comment" } } }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "on_demand",
      issueId, startedAt: new Date(), responsibleUserId: userId, wakeupRequestId: wake!.id,
      contextSnapshot: { ...context, taskId: issueId, conversationSessionGeneration: 0 } });
    const [identity] = await db.insert(runIdentityContexts).values({ companyId, runId, revision: 1, responsibleUserId: userId,
      messageId: commentId, cause: "conversation_message", correlationId: `chat-${runId}`, status: "accepted", acceptedAt: new Date() }).returning();
    await db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    const delegate: Express.Request["actor"] = { type: "agent", source: "agent_jwt", companyId, agentId, runId,
      onBehalfOfUserId: userId, onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    const app = routes(delegate);
    const id = randomUUID();
    // Made a minute ago, so it was there when the person wrote.
    const made = new Date(Date.now() - 60_000);
    await db.insert(approvals).values({ id, companyId, type: "request_board_approval", status: "pending",
      requestedByAgentId: requesterId, payload: { title: "Review the plan" }, createdAt: made, updatedAt: made });
    const path = `/api/approvals/${id}`;
    const decide = (verb: string) => request(app).post(`${path}/${verb}`).send({ decisionNote });
    const read = async () => (await request(person).get(path).expect(200)).body;
    const events = (status: string) => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityType, "approval"), eq(activityLog.entityId, id), eq(activityLog.action, `approval.${status}`)));
    return { companyId, userId, agentId, requesterId, otherId, runId, commentId, id, decide, read, events };
  }

  it.each(verbs)("rolls back %s when its activity insert fails, then records one decision on retry", async (verb, status) => {
    const { db } = ctx;
    const { companyId, userId, agentId, requesterId, runId, commentId, id, decide, read, events } = await setup();
    const linkedId = randomUUID();
    await db.insert(issues).values({ id: linkedId, companyId, title: "Prepare plan", status: "in_progress", assigneeAgentId: requesterId });
    await db.insert(issueApprovals).values({ companyId, issueId: linkedId, approvalId: id });
    await recordApprovalOwner(db, companyId, id);

    // Fail the actual INSERT, not the caller. NOT VALID leaves prior cases' events alone.
    await db.execute(sql`alter table activity_log add constraint refuse_decision check
      (action not in ('approval.approved', 'approval.rejected', 'approval.revision_requested')) not valid`);
    let failed;
    try {
      failed = await decide(verb);
    } finally {
      await db.execute(sql`alter table activity_log drop constraint refuse_decision`);
    }
    const before = await read();
    const beforeEvents = await events(status);
    const retry = await decide(verb);
    const after = await read();
    const rows = await events(status);
    expect({ fault: [failed.status, before.status, beforeEvents.length], retry: [retry.status, after.status, rows.length] })
      .toEqual({ fault: [500, "pending", 0], retry: [200, status, 1] });
    expect(before).toMatchObject(pending);
    expect(after).toMatchObject({ status, decisionNote, decidedByUserId: null, decidedByAgentId: agentId,
      decidedByRunId: runId, decidedForUserId: userId });
    expect(rows[0]).toMatchObject({
      actorType: "agent", actorId: agentId, agentId, runId,
      details: {
        type: "request_board_approval", answeredForUserId: userId, originCommentId: commentId,
        ownerAudienceReason: "escalation_owner", resolverAuthorizationReason: "allow_owner_primary_agent",
        handledForUserId: userId, receipt: { outcome: status, sourceId: id, actorAgentId: agentId,
          ...(verb === "approve" ? {} : { reason: decisionNote }) },
        ...(verb === "approve" ? { requestedByAgentId: requesterId, linkedIssueIds: [linkedId] } : {}),
      },
    });
  });

  for (const other of [false, true]) {
    const submitter = other ? "another primary agent of the person" : "the deciding agent";
    it.each(verbs)(`refuses %s when ${submitter} submitted a different requester's approval`, async (verb, status) => {
      const { db } = ctx;
      const { id, companyId, userId, agentId, otherId, decide, read, events } = await setup();
      // Older approvals can name a different requester. Some creation events have only the actor id.
      await db.insert(activityLog).values({ companyId, entityId: id, entityType: "approval", action: "approval.created",
        actorType: "agent", actorId: other ? otherId : agentId, agentId: other ? null : agentId });

      async function decideDuringReassignment() {
        // Only one primary per company and person. Change it after the initial binding read, before
        // the check of who raised the approval, then restore it before the locked recheck.
        const binding = and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId));
        let response!: Promise<request.Response>;
        let replied = false;
        const blocked = sql`select 1 from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`;
        await db.transaction(async approval => {
          await approval.select().from(approvals).where(eq(approvals.id, id)).for("update");
          await db.transaction(async policy => {
            await policy.execute(sql`lock table user_inbox_agent_policies in access exclusive mode`);
            response = decide(verb).then(result => { replied = true; return result; });
            await expect.poll(async () => (await policy.execute(blocked)).length, { timeout: 10_000 }).toBe(1);
            await policy.update(userCompanyPreferences).set({ primaryAgentId: otherId }).where(binding);
          });
          // Refusal ends the request. If allowed, the decision must wait for the approval lock.
          await expect.poll(async () => replied || (await approval.execute(blocked)).length > 0, { timeout: 10_000 }).toBe(true);
          await approval.update(userCompanyPreferences).set({ primaryAgentId: agentId }).where(binding);
        });
        return response;
      }

      const result = other ? await decideDuringReassignment() : await decide(verb);
      const saved = await read();
      expect({ http: result.status, code: result.body.code, status: saved.status, events: (await events(status)).length })
        .toEqual({ http: 403, code: other ? "card_raised_by_owner_agent" : "approval_requester_excluded", status: "pending", events: 0 });
      expect(saved).toMatchObject(pending);
    });
  }
});
