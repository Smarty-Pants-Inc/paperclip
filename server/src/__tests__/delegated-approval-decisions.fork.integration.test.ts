import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, heartbeatRuns,
  issueComments, issues, runIdentityContexts, userCompanyPreferences,
} from "@paperclipai/db";
import type { DecisionHistoryItem } from "@paperclipai/shared";
import { activityRoutes } from "../routes/activity.js";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { statedAnswers } from "./helpers/stated-answers.fork.js";

describeEmbeddedPostgres("delegated approval decisions", () => {
  const ctx = useEmbeddedPostgres("delegated-approvals-");

  async function plainApproval() {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Decisions");
    const company = `/api/companies/${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Pat", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const agentId = randomUUID();
    const requesterId = randomUUID();
    for (const [id, name] of [[agentId, "Pat's agent"], [requesterId, "Requester"]] as const) {
      // The requester doesn't accept on-demand wakes: no background process outlives the test database.
      await db.insert(agents).values({ id, companyId, name, role: "general", status: "idle", adapterType: "process",
        runtimeConfig: id === requesterId ? { heartbeat: { wakeOnDemand: false } } : {} });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id,
        status: "active", membershipRole: "member" });
    }
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
    const app = (who: typeof actor | Express.Request["actor"]) => routeApp(db, who as typeof actor, statedAnswers, primaryConversationWriteGate,
      primaryAgentListingRoutes, approvalRoutes, attentionRoutes, activityRoutes);
    const person = app(actor);
    const enabled = await request(person).put(`${company}/primary-agent/me/answers`).send({ enabled: true }).expect(200);
    expect(enabled.body).toMatchObject({ primaryAgentId: agentId, answersEnabled: true });

    const [work] = await db.insert(issues).values({ companyId, title: "Prepare the plan", status: "in_progress",
      assigneeAgentId: requesterId, createdByAgentId: requesterId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: requesterId, status: "running",
      invocationSource: "assignment", issueId: work!.id, startedAt: new Date() }).returning();
    const requester = app({ type: "agent", source: "agent_jwt", companyId, agentId: requesterId, runId: run!.id });
    const created = await request(requester).post(`${company}/approvals`)
      .send({ type: "request_board_approval", payload: { title: "Approve the plan" }, issueIds: [work!.id] }).expect(201);
    const id: string = created.body.id;
    const path = `/api/approvals/${id}`;

    // Origin A: the person's direct chat message, its single wake and the live run's accepted identity.
    const [chat] = await db.insert(issues).values({ companyId, title: "Plan", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", createdByUserId: userId }).returning();
    const issueId = chat!.id;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user",
      clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Please respond to the plan." }).returning();
    const commentId = comment!.id;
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
    const delegate = (membershipRole: string) => app({ type: "agent", source: "agent_jwt", companyId, agentId, runId,
      onBehalfOfUserId: userId, onBehalfOfMemberships: [{ companyId, membershipRole, status: "active" }] });
    return { company, companyId, userId, agentId, requesterId, runId, person, requester, delegate, id, path };
  }

  it("credits the person withdrawing after a delegated revision and keeps the agent's revision event", async () => {
    const { company, companyId, userId, agentId, requesterId, runId, person, delegate, id, path } = await plainApproval();
    await request(delegate("owner")).post(`${path}/request-revision`).send({ decisionNote: "Update the dates." }).expect(200);
    const delegated = { decidedByAgentId: agentId, decidedByRunId: runId, decidedForUserId: userId };
    const revised = await request(person).get(path).expect(200);
    expect(revised.body).toMatchObject({ status: "revision_requested", decidedByUserId: null, ...delegated });
    await request(person).post(`${path}/cancel`).send({ reason: "Plan withdrawn." }).expect(200);
    const cancelled = await request(person).get(path).expect(200);
    const activity = await request(person).get(`${company}/activity`).query({ entityType: "approval", entityId: id }).expect(200);
    expect(activity.body).toEqual(expect.arrayContaining([
      expect.objectContaining({ action: "approval.revision_requested", actorType: "agent", actorId: agentId, runId,
        details: expect.objectContaining({ answeredForUserId: userId }) }),
      expect.objectContaining({ action: "approval.cancelled", actorType: "user", actorId: userId }),
    ]));

    // Older withdrawals can still carry both the explicit decider and the preceding revision's delegation.
    const [legacy] = await ctx.db.insert(approvals).values({ companyId, type: "request_board_approval",
      requestedByAgentId: requesterId, payload: { title: "Earlier plan" }, status: "cancelled", decidedAt: new Date(),
      decidedByUserId: userId, ...delegated }).returning();
    const history = await request(person).get(`${company}/attention/history`).expect(200);
    // Load the UI consumer at runtime: its imports use Vite's resolution, not the server's NodeNext rules.
    const { decisionHistoryHeadline } = await import(new URL("../../../ui/src/lib/coordinator-attention.ts", import.meta.url).href);
    const items: DecisionHistoryItem[] = history.body.items;
    for (const approvalId of [id, legacy!.id]) {
      const item = items.find(row => row.sourceKind === "approval" && row.sourceId === approvalId);
      expect(item).toMatchObject({ resolvedByUserId: userId, resultOutcome: "withdrawn" });
      expect.soft(decisionHistoryHeadline(item!, new Map([[userId, "Pat"]]))).toBe("Withdrawn by @Pat");
      expect.soft(item).toMatchObject({ resolvedByAgentId: null, resolvedForUserId: null });
    }
    expect(cancelled.body).toMatchObject({ status: "cancelled", decidedByUserId: userId,
      decidedByAgentId: null, decidedByRunId: null, decidedForUserId: null });
  });

  it.each(["approve", "reject", "request-revision"])(
    "refuses a viewer's delegated %s even when company access only logs denials",
    async (verb) => {
      const { companyId, userId, requester, delegate, path } = await plainApproval();
      await ctx.db.update(companyMemberships).set({ membershipRole: "viewer" }).where(and(
        eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, userId),
      ));
      const previous = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
      try {
        process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = "shadow";
        const decision = await request(delegate("viewer")).post(`${path}/${verb}`).send({ decisionNote: "Review the plan." });
        const saved = await request(requester).get(path).expect(200);
        expect.soft(decision.status).toBe(403);
        expect(saved.body).toMatchObject({ status: "pending", decidedAt: null, decisionNote: null,
          decidedByUserId: null, decidedByAgentId: null, decidedByRunId: null, decidedForUserId: null });
      } finally {
        if (previous === undefined) delete process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
        else process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = previous;
      }
    },
  );
});
