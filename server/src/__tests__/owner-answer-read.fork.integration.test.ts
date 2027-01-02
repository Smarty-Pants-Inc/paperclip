import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships,
  heartbeatRuns, instanceUserRoles, issueApprovals, issueComments, issues, issueThreadInteractions, principalPermissionGrants, runIdentityContexts, userCompanyPreferences,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { approvalRoutes } from "../routes/approvals.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { recordApprovalOwner, recordCardOwner } from "../services/owner-answer-record.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { statedAnswers } from "./helpers/stated-answers.fork.js";
import { testSignIn } from "./helpers/test-sign-in.fork.js";

describeEmbeddedPostgres("primary agent answers require the person's own read", () => {
  const ctx = useEmbeddedPostgres("owner-answer-read-");
  const verbs = [
    ["approve", "approved"],
    ["reject", "rejected"],
    ["request-revision", "revision_requested"],
  ] as const;

  async function setup(visibility: "private" | "open") {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Answer access");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const agentId = randomUUID();
    const requesterId = randomUUID();
    for (const [id, name] of [[agentId, "Primary"], [requesterId, "Requester"]] as const) {
      await db.insert(agents).values({ id, companyId, name, role: "general", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id,
        status: "active", membershipRole: "member" });
    }
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
    const routes = (who: typeof actor | Express.Request["actor"]) =>
      routeApp(db, who as typeof actor, statedAnswers, primaryConversationWriteGate, primaryAgentListingRoutes, approvalRoutes, issueRoutes);
    const person = routes(actor);
    await request(person).put(`/api/companies/${companyId}/primary-agent/me/answers`).send({ enabled: true }).expect(200);

    // Origin A: one direct message, one claimed wake and its accepted identity.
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
    const taskId = randomUUID();
    await db.insert(issues).values({ id: taskId, companyId, title: "Draft", status: "in_progress",
      assigneeAgentId: requesterId, createdByAgentId: requesterId, visibility });
    return { companyId, userId, agentId, runId, chatId: issueId, requesterId, taskId, person, agent: routes(delegate) };
  }

  /** The dates of a card or an approval that was there when the person wrote. */
  const madeBefore = () => {
    const at = new Date(Date.now() - 60_000);
    return { createdAt: at, updatedAt: at };
  };

  async function approval(visibility: "private" | "open", via: "link" | "issueId" | "sourceIssueId" | "nothing" = "link",
    type = "request_board_approval") {
    const w = await setup(visibility);
    const { companyId, requesterId, taskId, userId, agentId } = w;
    const id = randomUUID();
    await ctx.db.insert(approvals).values({ id, companyId, type, requestedByAgentId: requesterId, ...madeBefore(),
      payload: { title: "Review the draft", ...(via === "link" || via === "nothing" ? {} : { [via]: taskId }) } });
    if (via === "link") {
      await ctx.db.insert(issueApprovals).values({ companyId, issueId: taskId, approvalId: id });
      await recordApprovalOwner(ctx.db, companyId, id);
    }
    const [initial] = await ctx.db.select().from(approvals).where(eq(approvals.id, id));
    const path = `/api/approvals/${id}`;
    const decide = (verb: string) => request(w.agent).post(`${path}/${verb}`).send({ decisionNote: "Review the draft." });
    async function state() {
      const [row] = await ctx.db.select().from(approvals).where(eq(approvals.id, id));
      const events = await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
        eq(activityLog.entityType, "approval"), eq(activityLog.entityId, id)));
      if (row!.status === "pending") expect(row).toEqual(initial);
      return { status: row!.status, dated: row!.decidedAt !== null, forPerson: row!.decidedForUserId === userId,
        byAgent: row!.decidedByAgentId === agentId, events: events.map(e => e.action).sort() };
    }
    return { ...w, id, path, decide, state };
  }

  const pending = { status: "pending", dated: false, forPerson: false, byAgent: false, events: [] };
  it.each(verbs)("refuses %s when the recipient cannot read the linked task", async (verb) => {
    const w = await approval("private");
    await request(w.person).get(w.path).expect(404);
    await request(w.person).post(`${w.path}/${verb}`).send({}).expect(404);
    const result = await w.decide(verb);
    expect({ http: result.status, code: result.body.code ?? result.body.details?.code, ...await w.state() })
      .toEqual({ http: 403, code: "board_access_required", ...pending });
  });

  it.each(verbs)("allows %s for the same recipient with a readable linked task", async (verb, status) => {
    const w = await approval("open");
    await request(w.person).get(w.path).expect(200);
    await w.decide(verb).expect(200);
    const events = verb === "approve" ? ["approval.approved", "approval.requester_wakeup_queued"] : [`approval.${status}`];
    expect(await w.state()).toEqual({ status, dated: true, forPerson: true, byAgent: true, events });
  });

  it.each(["issueId", "sourceIssueId"] as const)("also respects a private task named only in payload.%s", async (key) => {
    const w = await approval("private", key);
    await request(w.person).get(w.path).expect(404);
    const result = await w.decide("approve");
    expect({ http: result.status, ...await w.state() }).toEqual({ http: 403, ...pending });
  });

  it.each(verbs)("an approvals:decide grant row left in the database does not let the agent %s", async (verb) => {
    const leftoverGrant = (w: { companyId: string; agentId: string; userId: string }) => ctx.db.insert(principalPermissionGrants)
      .values({ companyId: w.companyId, principalType: "agent", principalId: w.agentId, permissionKey: "approvals:decide",
        scope: null, grantedByUserId: w.userId });
    const unreadable = await approval("private");
    await leftoverGrant(unreadable);
    const refused = await unreadable.decide(verb);
    expect({ http: refused.status, code: refused.body.code ?? refused.body.details?.code, ...await unreadable.state() })
      .toEqual({ http: 403, code: "board_access_required", ...pending });
    const switchedOff = await approval("open");
    await leftoverGrant(switchedOff);
    await request(switchedOff.person).put(`/api/companies/${switchedOff.companyId}/primary-agent/me/answers`)
      .send({ enabled: false }).expect(200);
    const result = await switchedOff.decide(verb);
    expect({ http: result.status, code: result.body.code, ...await switchedOff.state() })
      .toEqual({ http: 403, code: "delegation_not_enabled", ...pending });
  });

  it("checks the linked task again if it goes private while the decision waits on the approval", async () => {
    const w = await approval("open");
    let response!: Promise<request.Response>;
    await ctx.db.transaction(async tx => {
      await tx.select().from(approvals).where(eq(approvals.id, w.id)).for("update");
      response = w.decide("approve").then(r => r);
      await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
        where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`)).length, { timeout: 10_000 }).toBe(1);
      await tx.update(issues).set({ visibility: "private" }).where(eq(issues.id, w.taskId));
    });
    expect({ http: (await response).status, ...await w.state() }).toEqual({ http: 403, ...pending });
    await request(w.person).get(w.path).expect(404);
  });

  it("checks again for a newer message of the person's while the decision waits on the approval", async () => {
    const w = await approval("open");
    let response!: Promise<request.Response>;
    await ctx.db.transaction(async tx => {
      await tx.select().from(approvals).where(eq(approvals.id, w.id)).for("update");
      response = w.decide("approve").then(r => r);
      await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
        where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`)).length, { timeout: 10_000 }).toBe(1);
      await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.chatId, authorUserId: w.userId, authorType: "user",
        clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Stop. Do not approve anything." });
    });
    const result = await response;
    expect({ http: result.status, code: result.body.code ?? result.body.details?.code, ...await w.state() })
      .toEqual({ http: 403, code: "person_wrote_again", ...pending });
  });

  // With no linked task, the run that an approval wakes takes no person from a task: the approval stays the person's own.
  for (const via of ["nothing", "issueId", "sourceIssueId"] as const) {
    const unlinked = via === "nothing" ? "with no task" : `whose task is named only in payload.${via}`;
    it.each(["request_board_approval", "approve_ceo_strategy"].flatMap(type => verbs.map(([verb, status]) => [verb, type, status] as const)))(
      `leaves %s of a %s ${unlinked} to the person`, async (verb, type, status) => {
        const w = await approval("open", via, type);
        await request(w.person).get(w.path).expect(200);
        const started = async () => (await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, w.requesterId))).length
          + (await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, w.requesterId))).length;
        const result = await w.decide(verb);
        expect({ http: result.status, code: result.body.code, started: await started(), ...await w.state() })
          .toEqual({ http: 403, code: "approval_without_linked_task", started: 0, ...pending });
        await request(w.person).post(`${w.path}/${verb}`).send({}).expect(200);
        expect(await w.state()).toMatchObject({ status, dated: true, forPerson: false, byAgent: false });
      });
  }

  it("checks the link again if it is removed while the decision waits on the approval", async () => {
    const w = await approval("open");
    let response!: Promise<request.Response>;
    await ctx.db.transaction(async tx => {
      await tx.select().from(approvals).where(eq(approvals.id, w.id)).for("update");
      response = w.decide("approve").then(r => r);
      await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
        where not granted and pg_backend_pid() = any(pg_blocking_pids(pid)) limit 1`)).length, { timeout: 10_000 }).toBe(1);
      await tx.delete(issueApprovals).where(eq(issueApprovals.approvalId, w.id));
    });
    const result = await response;
    expect({ http: result.status, code: result.body.code ?? result.body.details?.code, ...await w.state() })
      .toEqual({ http: 403, code: "approval_without_linked_task", ...pending });
  });

  async function confirmation(visibility: "private" | "open") {
    const w = await setup(visibility);
    const { companyId, taskId, requesterId, userId } = w;
    const sourceRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: requesterId, status: "running",
      invocationSource: "assignment", issueId: taskId, startedAt: new Date() });
    const id = randomUUID();
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ id, companyId, issueId: taskId, sourceRunId,
      kind: "request_confirmation", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: requesterId,
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", resolverPolicyProvenance: "explicit",
      effectiveResolverPolicySource: "requested", addresseeUserId: userId, title: "Publish the draft?", ...madeBefore(),
      payload: { version: 1, prompt: "Publish the draft?", acceptLabel: "Publish", rejectLabel: "Hold" } }).returning();
    await recordCardOwner(ctx.db, card!);
    const path = `/api/issues/${taskId}`;
    const accept = () => request(w.agent).post(`${path}/interactions/${id}/accept`).send({});
    const read = async () => (await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id)))[0]!;
    const events = () => ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.action, "issue.thread_interaction_accepted")));
    return { ...w, path, accept, read, events };
  }

  it("does not accept an addressed confirmation on a task the addressee cannot read", async () => {
    const w = await confirmation("private");
    await request(w.person).get(w.path).expect(404);
    const before = await w.read();
    const result = await w.accept();
    const after = await w.read();
    expect({ http: result.status, status: after.status, byAgent: after.resolvedByAgentId === w.agentId,
      forPerson: after.resolvedForUserId === w.userId, events: (await w.events()).length })
      .toEqual({ http: 403, status: "pending", byAgent: false, forPerson: false, events: 0 });
    expect(after).toEqual(before);
    expect(await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, w.taskId))).toEqual([]);
    expect(await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, w.requesterId))).toEqual([]);
  });

  it("accepts the same confirmation for the addressee on a readable task", async () => {
    const w = await confirmation("open");
    await request(w.person).get(w.path).expect(200);
    await w.accept().expect(200);
    expect(await w.read()).toMatchObject({ status: "accepted", resolvedByAgentId: w.agentId,
      resolvedByRunId: w.runId, resolvedForUserId: w.userId });
    expect(await w.events()).toHaveLength(1);
  });

  // A cloud sign-in never takes admin rights from a stored instance_admin row, which older versions left behind, and
  // removes it. Until that person's next request the row is still there, and it must not widen what their agent answers.
  const CLOUD_TOKEN = "fixture-tenant-token";
  afterEach(() => { vi.unstubAllEnvs(); });
  const cloudManaged = () => vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", CLOUD_TOKEN);
  const leftoverAdminRow = (userId: string) => ctx.db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  const adminRows = (userId: string) => ctx.db.select().from(instanceUserRoles).where(eq(instanceUserRoles.userId, userId));
  /** The person's own read through the real sign-in of a cloud workspace. The server's own browser sign-in stands behind it. */
  function cloudSignedIn(userId: string, path: string) {
    const app = express();
    vi.stubEnv("BETTER_AUTH_SECRET", randomUUID());
    const { resolveSession } = testSignIn(ctx.db, "https://workspace.example");
    app.use(express.json(), actorMiddleware(ctx.db, { deploymentMode: "authenticated", resolveSession }));
    for (const factory of [approvalRoutes, issueRoutes]) app.use("/api", factory(ctx.db, {} as never));
    app.use(errorHandler);
    return request(app).get(path).set({ "x-paperclip-cloud-tenant-token": CLOUD_TOKEN, "x-paperclip-cloud-user-id": userId,
      "x-paperclip-cloud-user-email": `${userId}@example.test`, "x-paperclip-cloud-stack-id": "fixture-stack",
      "x-paperclip-cloud-stack-role": "member" });
  }

  it.each(verbs)("on a cloud workspace, a leftover admin row does not let the agent %s what the person cannot open", async (verb) => {
    cloudManaged();
    const w = await approval("private");
    await leftoverAdminRow(w.userId);
    const result = await w.decide(verb);
    const agent = { http: result.status, code: result.body.code ?? result.body.details?.code, ...await w.state() };
    expect(await adminRows(w.userId)).toHaveLength(1);
    const person = await cloudSignedIn(w.userId, w.path);
    expect({ person: person.status, agent }).toEqual({ person: 404, agent: { http: 403, code: "board_access_required", ...pending } });
    expect(await adminRows(w.userId)).toEqual([]);
  });

  it("on a cloud workspace, a leftover admin row does not let the agent answer a card on a task the person cannot open", async () => {
    cloudManaged();
    const w = await confirmation("private");
    await leftoverAdminRow(w.userId);
    const before = await w.read();
    const result = await w.accept();
    const agent = { http: result.status, status: (await w.read()).status, events: (await w.events()).length };
    expect(await adminRows(w.userId)).toHaveLength(1);
    const person = await cloudSignedIn(w.userId, w.path);
    expect({ person: person.status, agent }).toEqual({ person: 404, agent: { http: 403, status: "pending", events: 0 } });
    expect(await w.read()).toEqual(before);
  });

  it("on a cloud workspace, the agent still answers on a task the person reads as a member", async () => {
    cloudManaged();
    const card = await confirmation("open");
    await leftoverAdminRow(card.userId);
    await card.accept().expect(200);
    await cloudSignedIn(card.userId, card.path).expect(200);
    for (const [verb, status] of verbs) {
      const w = await approval("open");
      await leftoverAdminRow(w.userId);
      await w.decide(verb).expect(200);
      expect(await w.state()).toMatchObject({ status, forPerson: true, byAgent: true });
      await cloudSignedIn(w.userId, w.path).expect(200);
    }
  });

  it("on any other server, an instance admin's agent still answers what the admin can answer", async () => {
    // The workspace sign-in does not exist here: the same headers sign nobody in.
    const open = await confirmation("open");
    await cloudSignedIn(open.userId, open.path).expect(404);
    await request(open.person).get(open.path).expect(200);
    const card = await confirmation("private");
    await leftoverAdminRow(card.userId);
    await request(card.person).get(card.path).expect(200);
    await card.accept().expect(200);
    for (const [verb, status] of verbs) {
      const w = await approval("private");
      await leftoverAdminRow(w.userId);
      await request(w.person).get(w.path).expect(200);
      await w.decide(verb).expect(200);
      expect(await w.state()).toMatchObject({ status, forPerson: true, byAgent: true });
    }
  });
});
