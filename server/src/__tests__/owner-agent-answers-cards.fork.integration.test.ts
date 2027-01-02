// Fork suite: a person's own primary agent answers that person's cards and approvals, on its own server, when the person
// has turned on their own switch for the company. Black box through the real routes (issues, approvals, attention,
// agents, the switch) on a real database, with made-up people: P (an owner) and K (a member), SP and SK their primary
// agents, W a worker that runs for P, X an agent that raises cards. Each step's pass line is the route's answer and what
// it wrote. Every card is set up in a state a real path reaches: X's plain confirmations each on their own task (one agent's
// confirmations on one task replace each other), and the human-only question as the runner's question bridge writes it.
// A connected app's question (A27) is made by the tool gateway's own routes from a real app: a small MCP server on this
// box, connected by P through the connection routes.
import { createHash, randomUUID } from "node:crypto";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, request as rawRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, desc, eq, isNull, ne, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import express from "express";
import request from "supertest";
import { afterAll, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  budgetIncidents,
  agentSessionGoalActions,
  agentTaskSessions,
  agentWakeupRequests,
  approvalComments,
  approvals,
  authUsers,
  channelAccessMembers,
  channels,
  chatActions,
  chatConversations,
  chatEndpoints,
  chatExternalPrincipals,
  chatIdentityLinks,
  companies,
  companyMemberships,
  companySecretProposals,
  completionContracts,
  heartbeatRunEvents,
  heartbeatRuns,
  issueAccessGrants,
  issueApprovals,
  issueComments,
  issueExecutionDecisions,
  issueOwnerChanges,
  issues,
  issueQuestionResponseDeliveries,
  issueThreadInteractions,
  issueTreeHolds,
  mcpOauthClients,
  mcpOauthGrants,
  nativeRunFinalizations,
  nativeRunResults,
  ownerAnswerRecords,
  principalPermissionGrants,
  projects,
  decisions,
  recordRequirements,
  routineRevisions,
  runIdentityContexts,
  toolActionRequests,
  toolApplications,
  toolConnections,
  toolInvocations,
  toolMcpElicitations,
  userCompanyPreferences,
  userDecisionBehaviorEvents,
  userInboxAgentPolicies,
  workAssessments,
} from "@paperclipai/db";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { supportSessionChanges } from "../middleware/support-session-changes.js";
import { activityRoutes } from "../routes/activity.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { coordinationRoutes } from "../routes/coordination.js";
import { costRoutes } from "../routes/costs.js";
import { decisionQueueRoutes } from "../routes/decision-queues.js";
import { decisionRoutes } from "../routes/decisions.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { inboxDismissalRoutes } from "../routes/inbox-dismissals.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { issueRoutes } from "../routes/issues.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { projectRoutes } from "../routes/projects.js";
import { routineRoutes } from "../routes/routines.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { chatChannelService } from "../services/chat-channels.js";
import { createChatInboundAuthority } from "../services/chat-channels/inbound/authorization.js";
import { stopActiveConversationWork } from "../services/chat-channels/inbound/stop.js";
import { deleteCompany } from "../services/company-deletion.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { signedBy } from "../services/message-credential.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { recordApprovalOwner, recordCardOwner } from "../services/owner-answer-record.js";
import { evaluatePersonMessageOrigin } from "../services/person-message-origin.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPublicMcpTransfers } from "../services/public-mcp/file-transfers.js";
import { createPublicMcpOAuth, publicMcpConfig } from "../services/public-mcp/oauth.js";
import { applyRunnerGoalPrpEvent } from "../services/runner-goals.js";
import { commitToolActionReview } from "../services/tool-action-review.js";
import { forgetRunInteractions } from "../services/tool-access/connections/interaction-content-deletion.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { registerLocalRuntimeApiServer } from "../runtime-api.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { activityNames } from "./helpers/activity-names.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a person's own primary agent answers that person's cards and approvals (fork)", () => {
  const ctx = useEmbeddedPostgres("owner-agent-answers-");

  const QUESTION = {
    version: 1,
    questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", required: true,
      options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }],
  };
  const CONFIRMATION = { version: 1, prompt: "Ship the draft?", acceptLabel: "Ship", rejectLabel: "Hold" };

  async function person(companyId: string, name: string, role: string) {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: role, updatedAt: new Date() });
    return userId;
  }

  async function agent(companyId: string, name: string, permissions: Record<string, unknown> = {}) {
    const [row] = await ctx.db.insert(agents).values({ companyId, name, role: "general", status: "idle",
      adapterType: "process", permissions }).returning();
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: row!.id,
      status: "active", membershipRole: "member", updatedAt: new Date() });
    return row!.id;
  }

  /** The org OT: P (owner) and K (member), SP and SK their primary agents, W a worker, X an agent that raises cards. */
  async function world() {
    const seeded = await seedCompanyWithBoardAccess(ctx.db, "OT");
    const companyId = seeded.companyId;
    const P = seeded.userId;
    await ctx.db.insert(authUsers).values({ id: P, name: "Pat Example", email: `${P}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const K = await person(companyId, "Kim Example", "member");
    const SP = await agent(companyId, "Pat's agent");
    const SK = await agent(companyId, "Kim's agent");
    const W = await agent(companyId, "Worker");
    const X = await agent(companyId, "Asker");
    await ctx.db.insert(userCompanyPreferences).values([
      { companyId, userId: P, primaryAgentId: SP, primaryAgentInitialized: true },
      { companyId, userId: K, primaryAgentId: SK, primaryAgentInitialized: true },
    ]);
    const chat = async (agentId: string, userId: string, title: string) => (await ctx.db.insert(issues).values({
      companyId, title, status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active", createdByUserId: userId }).returning())[0]!.id;
    const pChat = await chat(SP, P, "Pat and Pat's agent");
    const kChat = await chat(SK, K, "Kim and Kim's agent");
    // X's own work task, made by X: a card there names no person but its addressee.
    const [work] = await ctx.db.insert(issues).values({ companyId, title: "Draft the launch note", status: "in_progress",
      assigneeAgentId: X, createdByAgentId: X }).returning();
    const xRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: xRun, companyId, agentId: X, status: "running",
      invocationSource: "assignment", issueId: work!.id, startedAt: new Date(), contextSnapshot: { issueId: work!.id } });
    const people = { type: "board", source: "session", companyIds: [companyId], isInstanceAdmin: false };
    const asP = { ...people, userId: P, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    const asK = { ...people, userId: K, memberships: [{ companyId, membershipRole: "member", status: "active" }] };
    return { companyId, P, K, SP, SK, W, X, pChat, kChat, work: work!.id, xRun, asP, asK };
  }
  type World = Awaited<ReturnType<typeof world>>;

  // The tool gateway and the connection routes as the server mounts them on a private, local-trusted instance (so the
  // gateway may reach an app on this box); one gateway for the suite, as one server has one.
  const gatewayOptions = { deploymentMode: "local_trusted" as const, deploymentExposure: "private" as const };
  let gateway: ReturnType<typeof createToolGatewayService> | null = null;
  const gatewayFor = (db: typeof ctx.db) => (gateway ??= createToolGatewayService(db,
    { ...gatewayOptions, toolActionSigningSecret: `row25-gateway-${randomUUID()}` }));
  // The channel routes stand before the task routes, as in the server: they take the comments of a task in a channel.
  // Files are kept on this box's disk, as a server without a bucket keeps them.
  const folder = mkdtempSync(path.join(tmpdir(), "owner-agent-answers-"));
  afterAll(() => { rmSync(folder, { recursive: true, force: true }); });
  const storage = createStorageService(createLocalDiskStorageProvider(path.join(folder, "storage")));
  const mounts = [(db: typeof ctx.db) => supportSessionChanges(db), primaryConversationWriteGate, (db: typeof ctx.db) => headlessChannelsSchemasRoutes(db),
    (db: typeof ctx.db) => issueRoutes(db, storage), (db: typeof ctx.db) => projectRoutes(db), (db: typeof ctx.db) => costRoutes(db), approvalRoutes, attentionRoutes, inboxDismissalRoutes, decisionQueueRoutes, primaryAgentListingRoutes,
    agentRoutes, (db: typeof ctx.db) => instanceSettingsRoutes(db), (db: typeof ctx.db) => toolAccessRoutes(db, gatewayOptions),
    (db: typeof ctx.db) => toolGatewayRoutes(db, gatewayFor(db)), (db: typeof ctx.db) => issueTreeControlRoutes(db), (db: typeof ctx.db) => headlessQueuesEventsRoutes(db),
    (db: typeof ctx.db) => decisionRoutes(db, { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) }), (db: typeof ctx.db) => secretRoutes(db), (db: typeof ctx.db) => coordinationRoutes(db), (db: typeof ctx.db) => routineRoutes(db)] as never[];
  const app = (actor: unknown) => routeApp(ctx.db, actor as never, ...(mounts as Parameters<typeof routeApp>[2][]));

  /**
   * A run of `agentId` started by `who`'s own Agent Chat message in their chat `chatId`, with the records the chat outbox
   * and run preparation write (the message with its client request id, the `conversation-comment:` wake with its wake
   * context, the run, and the run's accepted identity naming that message), unless `start` says otherwise.
   */
  async function runFrom(w: World, agentId: string, who: string, chatId: string, start: {
    initiating?: Partial<typeof agentWakeupRequests.$inferInsert> | null;
    joined?: Array<Partial<typeof agentWakeupRequests.$inferInsert>>;
    context?: Record<string, unknown>;
    /** The person's role in the company, as the run's credential carries it (their membership row says the same). */
    role?: string;
    /** When the person sent the message, and when the turn started: now, unless given. */
    sentAt?: Date;
    startedAt?: Date;
  } = {}) {
    const runId = randomUUID();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: chatId,
      authorUserId: who, authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session",
      ...(start.sentAt ? { createdAt: start.sentAt } : {}), body: "Please answer my card as we said." }).returning();
    const wakeContext = { source: "issue.comment", issueId: chatId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    let wakeupRequestId: string | null = null;
    if (start.initiating !== null) {
      const [wake] = await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId,
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "claimed",
        requestedByActorType: "user", requestedByActorId: who, idempotencyKey: `conversation-comment:${comment!.id}`,
        payload: { issueId: chatId, commentId: comment!.id, _paperclipWakeContext: wakeContext }, runId,
        ...(start.initiating ?? {}) }).returning();
      wakeupRequestId = wake!.id;
    }
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running",
      invocationSource: "on_demand", issueId: chatId, startedAt: start.startedAt ?? new Date(), responsibleUserId: who, wakeupRequestId,
      contextSnapshot: { issueId: chatId, taskId: chatId, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        conversationSessionGeneration: 0, ...(start.context ?? {}) } });
    const [identity] = await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId, revision: 1,
      responsibleUserId: who, messageId: comment!.id, cause: "conversation_message", correlationId: `chat-${runId}`,
      status: "accepted", acceptedAt: new Date() }).returning();
    await ctx.db.update(heartbeatRuns).set({ activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, runId));
    for (const joined of start.joined ?? []) {
      await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId, source: "on_demand",
        reason: "issue_commented", status: "coalesced", runId, ...joined });
    }
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: who,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: start.role ?? (who === w.P ? "owner" : "member"),
        status: "active" }] };
    return { runId, commentId: comment!.id, sentAt: comment!.createdAt, actor, http: app(actor) };
  }

  /** SP in a turn that P's next message starts. It may answer what was there when P wrote it, made by a route or not. */
  const nextTurn = (w: World, start: Parameters<typeof runFrom>[4] = {}) => runFrom(w, w.SP, w.P, w.pChat, start);

  /** A task of X's own, made by X unless `values` says otherwise. */
  async function task(w: World, values: Record<string, unknown> = {}) {
    return (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Launch step", status: "in_progress",
      assigneeAgentId: w.X, createdByAgentId: w.X, ...values } as never).returning())[0]!.id as string;
  }

  /**
   * X's plain human-only confirmation for P, made on its own new task (unless `values.issueId` names one), as X's own
   * call to the interaction route makes it: requested human_only, explicit, addressed to P, continuation wake_assignee.
   * Made a minute ago, so it was there when P wrote.
   */
  async function card(w: World, values: Record<string, unknown> = {}) {
    const issueId = (values.issueId as string | undefined) ?? await task(w);
    const made = new Date(Date.now() - 60_000);
    const [row] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId,
      kind: "request_confirmation", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: w.X,
      sourceRunId: w.xRun, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested", addresseeUserId: w.P,
      title: "Ship the draft?", payload: CONFIRMATION, createdAt: made, updatedAt: made, ...values, issueId } as never).returning();
    // The record of whose card it is, as the interaction route writes it in the same step.
    await recordCardOwner(ctx.db, row!);
    return row!;
  }

  const accept = (http: ReturnType<typeof app>, issueId: string, cardId: string) =>
    request(http).post(`/api/issues/${issueId}/interactions/${cardId}/accept`).send({});
  const acceptCard = (http: ReturnType<typeof app>, row: { issueId: string; id: string }) => accept(http, row.issueId, row.id);
  const switchFor = (w: World, actor: unknown, enabled: boolean) =>
    request(app(actor)).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled });
  const codeOf = (res: { body: { code?: string; details?: { code?: string } } }) => res.body.code ?? res.body.details?.code;
  const status = async (cardId: string) => (await ctx.db.select({ status: issueThreadInteractions.status })
    .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, cardId)))[0]!.status;
  const resolvedFor = async (cardId: string) => (await ctx.db.execute(sql`select resolved_by_agent_id, resolved_by_run_id,
    resolved_by_user_id, resolved_for_user_id from issue_thread_interactions where id = ${cardId}`) as unknown as Array<Record<string, string | null>>)[0];
  const activityFor = (w: World, action: string) => ctx.db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.action, action)));
  const wakesOf = (agentId: string) => ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))
    .orderBy(agentWakeupRequests.requestedAt);
  const inboxGrants = async (w: World) => ctx.db.execute(sql`select principal_id, scope from principal_permission_grants
    where company_id = ${w.companyId} and permission_key = 'inbox:read' order by principal_id`) as unknown as Promise<Array<Record<string, unknown>>>;
  /** The Inbox's decider-behaviour rows of this company (written only while the instance's decision prioritization is on). */
  const behaviourRows = (w: World) => ctx.db.select({ userId: userDecisionBehaviorEvents.userId,
    sourceId: userDecisionBehaviorEvents.sourceId, action: userDecisionBehaviorEvents.action })
    .from(userDecisionBehaviorEvents).where(eq(userDecisionBehaviorEvents.companyId, w.companyId));
  /** An instance admin turns the Inbox's decision prioritization on or off, through the instance settings route. */
  const decisionPrioritization = async (w: World, enabled: boolean) => {
    const res = await request(app({ ...w.asP, isInstanceAdmin: true })).patch("/api/instance/settings/experimental")
      .send({ enableDecisionPrioritization: enabled });
    expect(res.status, res.text).toBe(200);
  };
  /** The run of a wake, as the queue left it. */
  const runOf = async (runId: string | null) => runId ? (await ctx.db.select({ status: heartbeatRuns.status,
    errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0] ?? null : null;

  it("A0, A1: with P's switch on, SP answers P's human-only bridge question from P's own message, recorded as SP for P", async () => {
    const w = await world();
    // A0: the binding, the switch and the inbox policy as the routes read them. The switch writes no grant.
    const turnedOn = await switchFor(w, w.asP, true);
    expect(turnedOn.status, turnedOn.text).toBe(200);
    expect(turnedOn.body).toMatchObject({ primaryAgentId: w.SP, answersEnabled: true });
    expect(await inboxGrants(w)).toEqual([]);
    expect(await ctx.db.select().from(userInboxAgentPolicies).where(eq(userInboxAgentPolicies.userId, w.P))).toEqual([]);

    // The question as the runner's question bridge makes it on X's task, which P made: human_only, no addressee,
    // continuation none; its fresh audience is P by `instigator`.
    const pTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const [question] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: pTask,
      kind: "ask_user_questions", status: "pending", continuationPolicy: "none", createdByAgentId: w.X,
      sourceRunId: w.xRun, requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "explicit", effectiveResolverPolicySource: "requested",
      idempotencyKey: `native-question:${w.xRun}:request-1`, title: "Pick a color", payload: QUESTION } as never).returning();
    await recordCardOwner(ctx.db, question!);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await request(sp.http).post(`/api/issues/${pTask}/interactions/${question!.id}/respond`)
      .send({ answers: [{ questionId: "color", optionIds: ["green"] }] });
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "answered", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    expect(await resolvedFor(question!.id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: sp.runId,
      resolved_by_user_id: null, resolved_for_user_id: w.P });
    const rows = await activityFor(w, "issue.thread_interaction_answered");
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: sp.runId });
    expect(rows[0]!.details).toMatchObject({ interactionId: question!.id, answeredForUserId: w.P,
      originCommentId: sp.commentId, resolverAuthorizationReason: "allow_owner_primary_agent", ownerAudienceReason: "instigator",
      handledForUserId: w.P, receipt: { outcome: "answered", actorUserId: null, actorAgentId: w.SP, sourceId: question!.id } });
    // Continuation none: no continuation wake. The answer wakes the task's assignee X once, as any agent's answer on
    // a task does (issues route: source automation, reason issue_commented, mutation interaction), requested by SP.
    // Ruling 95: the wake names SP, for P.
    expect((await wakesOf(w.X)).map(row => ({ source: row.source, reason: row.reason, actorType: row.requestedByActorType,
      actorId: row.requestedByActorId, interactionId: (row.payload as Record<string, unknown>).interactionId,
      answeredForUserId: (row.payload as Record<string, unknown>).answeredForUserId }))).toEqual([
      { source: "automation", reason: "issue_commented", actorType: "agent", actorId: w.SP, interactionId: question!.id,
        answeredForUserId: w.P }]);
  }, 60_000);

  it("A1v: item verdicts record each item's author: P's item as P, SP's item as SP for P; a quality-review item stays", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const items = [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" },
      { id: "claims", label: "Claims", qualityReview: { key: "claims-check" } }];
    // X's own run on the task has set its responsible person, as every run on a task does.
    const verdicts = await card(w, { kind: "request_item_verdicts", title: "Review the sections",
      issueId: await task(w, { responsibleUserId: w.P }),
      payload: { version: 1, prompt: "Review each section", items, verdicts: ["approve", "reject"], requireReasonOn: ["reject"] } });
    const byP = await request(app(w.asP)).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "intro", verdict: "approve" }] });
    expect(byP.status, byP.text).toBe(200);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const quality = await request(sp.http).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "claims", verdict: "approve" }] });
    expect([quality.status, codeOf(quality)]).toEqual([403, "interaction_human_only"]);
    const bySP = await request(sp.http).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id: "pricing", verdict: "approve" }] });
    expect(bySP.status, bySP.text).toBe(200);
    const resultItems = (bySP.body.result.items as Array<Record<string, unknown>>);
    expect(resultItems.find(item => item.id === "intro")).toMatchObject({ resolvedByUserId: w.P });
    expect(resultItems.find(item => item.id === "intro")!.resolvedForUserId).toBeUndefined();
    expect(resultItems.find(item => item.id === "pricing")).toMatchObject({ resolvedByAgentId: w.SP, resolvedByRunId: sp.runId,
      resolvedForUserId: w.P });
    expect(resultItems.find(item => item.id === "pricing")!.resolvedByUserId).toBeUndefined();
  }, 60_000);

  it("A1w: on a task with no responsible person, the run that P's first item answer starts fills in P, and SP may not give the next item", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const items = [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }];
    const verdicts = await card(w, { kind: "request_item_verdicts", title: "Review the sections",
      payload: { version: 1, prompt: "Review each section", items, verdicts: ["approve", "reject"], requireReasonOn: ["reject"] } });
    const verdict = (http: ReturnType<typeof app>, id: string) => request(http)
      .post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`).send({ verdicts: [{ id, verdict: "approve" }] });
    expect((await verdict(app(w.asP), "intro")).status).toBe(200);
    await expect.poll(async () => (await ctx.db.select({ userId: issues.responsibleUserId }).from(issues)
      .where(eq(issues.id, verdicts.issueId)))[0]!.userId, { timeout: 15_000 }).toBe(w.P);
    expect(answerOf(await verdict((await runFrom(w, w.SP, w.P, w.pChat)).http, "pricing"))).toEqual(NOT_THEIRS);
    expect((await verdict(app(w.asP), "pricing")).status).toBe(200);
  }, 60_000);

  /** The task's own row, as the routes left it. */
  const taskRow = async (issueId: string) => (await ctx.db.select({ status: issues.status, workMode: issues.workMode,
    assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId }).from(issues).where(eq(issues.id, issueId)))[0]!;
  /** The record of the task update an accept made (the route's `issue.updated` row with source request_confirmation_accept). */
  const acceptTaskUpdates = async (w: World, issueId: string) => (await activityFor(w, "issue.updated"))
    .filter(row => row.entityId === issueId && (row.details as Record<string, unknown>).source === "request_confirmation_accept");

  it("A1t: SP's accept makes the task updates P's accept makes (the task returns to its asker; a plan starts), each naming SP, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // Return (the third branch): X's confirmation on a task assigned to P goes back to X when P accepts; so when SP does.
    const pTask = await task(w, { assigneeAgentId: null, assigneeUserId: w.P });
    const toReturn = await card(w, { issueId: pTask });
    const returned = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await acceptCard(returned.http, toReturn);
    expect(res.status, res.text).toBe(200);
    expect(await taskRow(pTask)).toMatchObject({ status: "todo", assigneeAgentId: w.X, assigneeUserId: null });
    const [returnRecord] = await acceptTaskUpdates(w, pTask);
    expect(returnRecord).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: returned.runId });
    expect(returnRecord!.details).toMatchObject({ status: "todo", assigneeAgentId: w.X, assigneeUserId: null,
      interactionId: toReturn.id, answeredForUserId: w.P, originCommentId: returned.commentId });
    // The continuation: X is woken for its returned task, by SP, for P.
    expect((await wakesOf(w.X)).filter(row => (row.payload as Record<string, unknown>).interactionId === toReturn.id)
      .map(row => [row.reason, row.requestedByActorType, row.requestedByActorId, (row.payload as Record<string, unknown>).answeredForUserId]))
      .toEqual([["issue_commented", "agent", w.SP, w.P]]);

    // Start (the fourth branch): X's plan confirmation on a planning task; P wrote the plan, signed in.
    const planTask = await task(w, { workMode: "planning" });
    const plan = await request(app(w.asP)).put(`/api/issues/${planTask}/documents/plan`)
      .send({ format: "markdown", body: "1. Draft the note.\n2. Send it." });
    expect(plan.status, plan.text).toBe(201);
    const planCard = await card(w, { issueId: planTask, title: "Start on the plan?", payload: { ...CONFIRMATION,
      prompt: "Start on the plan?", target: { type: "issue_document", issueId: planTask, key: "plan",
        revisionId: plan.body.latestRevisionId } } });
    const started = await runFrom(w, w.SP, w.P, w.pChat);
    const startRes = await acceptCard(started.http, planCard);
    expect(startRes.status, startRes.text).toBe(200);
    expect(await taskRow(planTask)).toMatchObject({ workMode: "standard", assigneeAgentId: w.X });
    const [startRecord] = await acceptTaskUpdates(w, planTask);
    expect(startRecord).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: started.runId });
    expect(startRecord!.details).toMatchObject({ workMode: "standard", interactionId: planCard.id, answeredForUserId: w.P });
    // The first two branches are not reached by SP: a repository grant's card is governed (A11), and a native
    // completion review is refused by the acting run's assignment check under the lock (A26).
  }, 60_000);

  it("A2: with P's switch never turned on, SP is refused with delegation_not_enabled and the card stays pending", async () => {
    const w = await world();
    const confirmation = await card(w);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A2c: P's switch is per company: on in A and off in B, P's card in B is refused delegation_not_enabled, and nothing of A is written", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // Company B, where P is a member too, with P's main agent there (a main agent is always one of its company's own
    // agents) and P's chat with it. P's switch in B stays off.
    const b = await seedCompanyWithBoardAccess(ctx.db, "OB");
    await ctx.db.insert(companyMemberships).values({ companyId: b.companyId, principalType: "user", principalId: w.P,
      status: "active", membershipRole: "member", updatedAt: new Date() });
    const spB = await agent(b.companyId, "Pat's agent");
    const xB = await agent(b.companyId, "Asker");
    await ctx.db.insert(userCompanyPreferences).values({ companyId: b.companyId, userId: w.P, primaryAgentId: spB,
      primaryAgentInitialized: true });
    const pChatB = (await ctx.db.insert(issues).values({ companyId: b.companyId, title: "Pat and Pat's agent",
      status: "in_progress", assigneeAgentId: spB, conversationAgentId: spB, conversationUserId: w.P,
      conversationState: "active", createdByUserId: w.P }).returning())[0]!.id;
    const bTask = (await ctx.db.insert(issues).values({ companyId: b.companyId, title: "Launch step", status: "in_progress",
      assigneeAgentId: xB, createdByAgentId: xB }).returning())[0]!.id;
    const [bCard] = await ctx.db.insert(issueThreadInteractions).values({ companyId: b.companyId, issueId: bTask,
      kind: "request_confirmation", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: xB,
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", resolverPolicyProvenance: "explicit",
      effectiveResolverPolicySource: "requested", addresseeUserId: w.P, title: "Ship the draft?", payload: CONFIRMATION } as never)
      .returning();
    const aPreferenceBefore = await ctx.db.select().from(userCompanyPreferences).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    const aActivityBefore = (await ctx.db.select({ id: activityLog.id }).from(activityLog)
      .where(eq(activityLog.companyId, w.companyId))).length;
    const inB = await runFrom({ ...w, companyId: b.companyId, pChat: pChatB }, spB, w.P, pChatB, { role: "member" });
    const res = await acceptCard(inB.http, bCard!);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(bCard!.id)).toBe("pending");
    expect(await ctx.db.select().from(userCompanyPreferences).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)))).toEqual(aPreferenceBefore);
    expect((await ctx.db.select({ id: activityLog.id }).from(activityLog)
      .where(eq(activityLog.companyId, w.companyId))).length).toBe(aActivityBefore);
    // And the other way: P's card in A is still answered by SP in A.
    const aCard = await card(w);
    const inA = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, aCard);
    expect(inA.status, inA.text).toBe(200);
  }, 60_000);

  it("A3: a card addressed to K is refused to SP as today, and stays pending", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forK = await card(w, { addresseeUserId: w.K });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, forK);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(forK.id)).toBe("pending");
  }, 60_000);

  it("A4: unaddressed cards are P's only by the fresh audience: assignee K no; instigator P yes; decision owner P yes; requester P (an approval) no; P's chat with X yes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const forKTask = await task(w, { assigneeUserId: w.K, assigneeAgentId: null });
    const byPTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const ownerTask = await task(w);
    const xChat = await task(w, { conversationAgentId: w.X, conversationUserId: w.P, conversationState: "active",
      createdByAgentId: null, createdByUserId: w.P });
    const unaddressed = (issueId: string) => card(w, { issueId, addresseeUserId: null });
    const run = async () => (await runFrom(w, w.SP, w.P, w.pChat)).http;

    const toK = await acceptCard(await run(), await unaddressed(forKTask));
    expect([toK.status, codeOf(toK)]).toEqual([403, "interaction_human_only"]);
    const byInstigator = await acceptCard(await run(), await unaddressed(byPTask));
    expect(byInstigator.status, byInstigator.text).toBe(200);
    expect(byInstigator.body.resolvedForUserId).toBe(w.P);
    const byOwner = await acceptCard(await run(), await unaddressed(ownerTask));
    expect(byOwner.status, byOwner.text).toBe(200);
    // The chat gate (primary-agent-gates.ts primaryConversationWriteGate -> authorization decidePrimaryConversationWrite)
    // passes an agent acting for P in P's own conversation; the card's fresh audience is P by `conversation`.
    const inChat = await acceptCard(await run(), await unaddressed(xChat));
    expect(inChat.status, inChat.text).toBe(200);
    const [requested] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
      requestedByUserId: w.P, payload: { title: "Approve the plan" } }).returning();
    const byRequester = await request(await run()).post(`/api/approvals/${requested!.id}/approve`).send({});
    expect([byRequester.status, codeOf(byRequester)]).toEqual([403, "board_access_required"]);
  }, 90_000);

  it("A5: SP may not accept the confirmation it raised for P in their chat; P's reply there, recorded by the relay, is the answer", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const own = await card(w, { issueId: w.pChat, createdByAgentId: w.SP, sourceRunId: earlier.runId, title: "Ship the draft?" });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const refused = await acceptCard(sp.http, own);
    expect([refused.status, codeOf(refused)]).toEqual([403, "card_raised_by_owner_agent"]);
    // P says yes in the chat, after the card; SP, the chat's running responder, records the reply through the relay.
    await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      authorUserId: w.P, authorType: "user", body: "Yes, ship it." }).returning();
    const relayed = await request(sp.http).post(`/api/issues/${w.pChat}/interactions/${own.id}/resolve-from-comment`)
      .send({ commentId: reply!.id, decision: "accept" });
    expect(relayed.status, relayed.text).toBe(200);
    expect(relayed.body.interaction).toMatchObject({ status: "accepted", result: { commentId: reply!.id },
      resolutionSource: "relayed_human_decision" });
    const [logged] = await activityFor(w, "issue.thread_interaction_accepted");
    expect(logged!.details).toMatchObject({ resolution: "relayed_human_decision", responseCommentId: reply!.id });
  }, 60_000);

  it("A6: runs that P's own message did not start, alone, are refused with the origin codes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const cases: Array<[string, Parameters<typeof runFrom>[4], string]> = [
      ["a wake from X's comment", { initiating: { requestedByActorType: "agent", requestedByActorId: w.X } }, "origin_not_person"],
      ["a routine", { initiating: { source: "timer", reason: "routine_scheduled", requestedByActorType: "system",
        requestedByActorId: "routine-scheduler", idempotencyKey: `routine:${randomUUID()}` } }, "origin_not_person"],
      ["a monitor", { initiating: { source: "automation", reason: "issue_monitor_due", requestedByActorType: "system",
        requestedByActorId: "monitor", idempotencyKey: `monitor:${randomUUID()}` } }, "origin_not_person"],
      ["P's message joined by X's comment", { joined: [{ requestedByActorType: "agent", requestedByActorId: w.X,
        idempotencyKey: `comment:${randomUUID()}`, payload: { issueId: w.pChat } }] }, "origin_mixed"],
      ["a person from the company's default", { context: { executionIdentityCause: "company_default" } }, "origin_not_person"],
      ["a retry with no record of its start", { initiating: null, context: { retryOfRunId: randomUUID() } }, "origin_unproven"],
    ];
    for (const [label, start, code] of cases) {
      const confirmation = await card(w);
      const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat, start)).http, confirmation);
      expect([label, res.status, codeOf(res)]).toEqual([label, 403, code]);
      expect(await status(confirmation.id)).toBe("pending");
    }
  }, 120_000);

  it("A7: W on P's card, SK on P's card, SK on K's own card with K's switch off, and the set-up login are refused as today", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const pCard = await card(w);
    const byWorker = await acceptCard((await runFrom(w, w.W, w.P, w.pChat)).http, pCard);
    expect([byWorker.status, codeOf(byWorker)]).toEqual([403, "interaction_human_only"]);
    const sk = await runFrom(w, w.SK, w.K, w.kChat);
    const byOther = await acceptCard(sk.http, pCard);
    expect([byOther.status, codeOf(byOther)]).toEqual([403, "interaction_human_only"]);
    const kCard = await card(w, { addresseeUserId: w.K });
    const onOwn = await acceptCard(sk.http, kCard);
    expect([onOwn.status, codeOf(onOwn)]).toEqual([403, "delegation_not_enabled"]);
    // The set-up login (a board key, not the person signed in) cannot turn the switch on for P.
    expect((await switchFor(w, { ...w.asP, source: "board_key" }, true)).status).toBe(403);
    expect(await status(pCard.id)).toBe("pending");
    expect(await status(kCard.id)).toBe("pending");
  }, 60_000);

  it("A8: P's inbox policy disabled refuses SP with inbox_management_disabled; back to open, SP answers", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.insert(userInboxAgentPolicies).values({ companyId: w.companyId, userId: w.P, mode: "disabled" });
    const confirmation = await card(w);
    const disabled = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([disabled.status, codeOf(disabled)]).toEqual([403, "inbox_management_disabled"]);
    await ctx.db.update(userInboxAgentPolicies).set({ mode: "open" }).where(eq(userInboxAgentPolicies.userId, w.P));
    const open = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect(open.status, open.text).toBe(200);
  }, 60_000);

  it("A9: SP approves, rejects and sends back P's plain approvals as SP for P, each with its own wake; the others are refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    // The Inbox's decision prioritization on, so that a person's decision writes its behaviour row (ruling 95's check).
    await decisionPrioritization(w, true);
    try {
      // Plain: made through the approvals route (its whole effect is the row, its task link and the requester's wake), by X.
      const x = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: w.xRun };
      const plain = async (title: string, linkedTask?: string) => {
        const made = await request(app(x)).post(`/api/companies/${w.companyId}/approvals`)
          .send({ type: "request_board_approval", payload: { title }, issueIds: [linkedTask ?? await task(w)] });
        expect(made.status, made.text).toBe(201);
        return made.body as { id: string };
      };
      const decide = async (id: string, verb: string, body: Record<string, unknown> = {}) => {
        const sp = await runFrom(w, w.SP, w.P, w.pChat);
        return { sp, res: await request(sp.http).post(`/api/approvals/${id}/${verb}`).send(body) };
      };
      const approvalWakes = async (agentId: string) => (await wakesOf(agentId))
        .filter(row => typeof row.reason === "string" && row.reason.startsWith("approval_"));

      const toApprove = await plain("Approve the launch plan");
      const approved = await decide(toApprove.id, "approve", { decisionNote: "As Pat said." });
      expect(approved.res.status, approved.res.text).toBe(200);
      expect(approved.res.body).toMatchObject({ status: "approved", decidedByUserId: null, decidedByAgentId: w.SP,
        decidedByRunId: approved.sp.runId, decidedForUserId: w.P });
      const [decidedRow] = await activityFor(w, "approval.approved");
      expect(decidedRow).toMatchObject({ actorType: "agent", actorId: w.SP, agentId: w.SP, runId: approved.sp.runId });
      expect(decidedRow!.details).toMatchObject({ answeredForUserId: w.P, originCommentId: approved.sp.commentId,
        handledForUserId: w.P, receipt: { outcome: "approved", actorAgentId: w.SP } });
      // Approve: the requester is woken, by the agent, for P; the wake carries the agent as its interaction origin and is
      // delivered: the queue claims it and starts its run (the agent-interaction delivery rules admit it).
      await expect.poll(async () => (await approvalWakes(w.X)).map(row =>
        [row.reason, row.requestedByActorType, row.requestedByActorId, (row.payload as Record<string, unknown>).answeredForUserId]),
      { timeout: 10_000 }).toEqual([["approval_approved", "agent", w.SP, w.P]]);
      const [requesterWake] = await approvalWakes(w.X);
      expect((requesterWake!.payload as Record<string, unknown>).interactionOrigin).toEqual({ actorType: "agent", actorId: w.SP });
      await expect.poll(async () => {
        const [wake] = (await wakesOf(w.X)).filter(row => row.id === requesterWake!.id);
        const run = await runOf(wake!.runId);
        return { claimed: Boolean(wake!.runId) && run !== null && run.status !== "queued",
          refused: wake!.error === "agent_interaction_delivery_denied" || run?.errorCode === "agent_interaction_delivery_denied" };
      }, { timeout: 15_000 }).toEqual({ claimed: true, refused: false });
      const [woke] = await activityFor(w, "approval.requester_wakeup_queued");
      expect(woke).toMatchObject({ actorType: "agent", actorId: w.SP, details: { answeredForUserId: w.P } });

      // Reject: no requester wake of its own. Its review-path processing wakes the same agent X as the assignee of the
      // linked task whose review path the decision ended.
      const reviewTask = await task(w, { status: "in_review" });
      const toReject = await plain("Approve the second plan", reviewTask);
      const rejected = await decide(toReject.id, "reject", { decisionNote: "Not this week." });
      expect(rejected.res.status, rejected.res.text).toBe(200);
      expect(rejected.res.body).toMatchObject({ status: "rejected", decidedByAgentId: w.SP, decidedForUserId: w.P, decidedByUserId: null });
      expect(await activityFor(w, "approval.rejected")).toEqual([expect.objectContaining({ actorType: "agent", actorId: w.SP })]);
      // Request-revision: no wake.
      const toRevise = await plain("Approve the third plan");
      const revised = await decide(toRevise.id, "request-revision", { decisionNote: "Shorter." });
      expect(revised.res.status, revised.res.text).toBe(200);
      expect(revised.res.body).toMatchObject({ status: "revision_requested", decidedByAgentId: w.SP, decidedForUserId: w.P,
        decidedByUserId: null });
      // X's approval wakes by cause: one as requester (approve), one as the assignee of the task whose review path the
      // reject ended; none for the revision. Each names SP, for P.
      expect((await approvalWakes(w.X)).map(row => {
        const payload = row.payload as Record<string, unknown>;
        return [row.reason, payload.approvalId, payload.reviewPathLost === true ? "review_path" : "requester",
          row.requestedByActorType, row.requestedByActorId, payload.answeredForUserId];
      })).toEqual([
        ["approval_approved", toApprove.id, "requester", "agent", w.SP, w.P],
        ["approval_rejected", toReject.id, "review_path", "agent", w.SP, w.P],
      ]);

      // The refused case: a requester that takes no work from other agents. The approve wake named for SP is refused by
      // the delivery rules; the refusal stands on the agent's wake, and no person's wake is made in its place.
      const closed = await agent(w.companyId, "Closed asker", { interactions: { canReceiveAssignmentsFromAgents: false } });
      const [fromClosed] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
        requestedByAgentId: closed, payload: { title: "Approve the closed plan" } }).returning();
      const closedTask = await task(w, { assigneeAgentId: closed, createdByAgentId: closed });
      await ctx.db.execute(sql`insert into issue_approvals (company_id, issue_id, approval_id) values (${w.companyId}, ${closedTask}, ${fromClosed!.id})`);
      await recordApprovalOwner(ctx.db, w.companyId, fromClosed!.id);
      const closedDecision = await decide(fromClosed!.id, "approve");
      expect(closedDecision.res.status, closedDecision.res.text).toBe(200);
      await expect.poll(async () => (await wakesOf(closed)).map(row => [row.reason, row.status, row.error,
        row.requestedByActorType, row.requestedByActorId]), { timeout: 15_000 })
        .toEqual([["approval_approved", "skipped", "agent_interaction_delivery_denied", "agent", w.SP]]);
      const [refusedWake] = await wakesOf(closed);
      expect((refusedWake!.payload as Record<string, unknown>).interactionPermissionDenials).toMatchObject({
        assignment: { code: "agent_interaction_denied", permission: "canReceiveAssignmentsFromAgents", actorAgentId: w.SP } });

      // No decider-behaviour row names P for SP's decisions (ruling 95). P's own decision writes one (the control).
      const byP = await plain("Approve the fourth plan");
      const pDecision = await request(app(w.asP)).post(`/api/approvals/${byP.id}/approve`).send({});
      expect(pDecision.status, pDecision.text).toBe(200);
      await expect.poll(async () => (await behaviourRows(w)).filter(row => row.sourceId === byP.id), { timeout: 10_000 })
        .toEqual([{ userId: w.P, sourceId: byP.id, action: "resolved" }]);
      const agentDecided = new Set([toApprove.id, toReject.id, toRevise.id, fromClosed!.id]);
      expect((await behaviourRows(w)).filter(row => agentDecided.has(row.sourceId))).toEqual([]);

      const approval = async (values: Record<string, unknown>) => (await ctx.db.insert(approvals).values({
        companyId: w.companyId, type: "request_board_approval", requestedByAgentId: w.X,
        payload: { title: "Approve the launch plan" }, ...values } as never).returning())[0]! as { id: string };
      // K is the person of K's approval: its linked task is assigned to K.
      const kTask = await task(w, { assigneeUserId: w.K, assigneeAgentId: null });
      const forK = await approval({});
      await ctx.db.execute(sql`insert into issue_approvals (company_id, issue_id, approval_id) values (${w.companyId}, ${kTask}, ${forK.id})`);
      const toK = (await decide(forK.id, "approve")).res;
      expect([toK.status, codeOf(toK)]).toEqual([403, "board_access_required"]);
      const own = (await decide((await approval({ requestedByAgentId: w.SP })).id, "approve")).res;
      expect([own.status, codeOf(own)]).toEqual([403, "approval_requester_excluded"]);
      const review = (await decide((await approval({ payload: { title: "Review", kind: "record_requirement_review" } })).id, "approve")).res;
      expect([review.status, codeOf(review)]).toEqual([403, "board_access_required"]);
      const budget = (await decide((await approval({ type: "budget_override_required", payload: { title: "Budget" } })).id, "approve")).res;
      expect([budget.status, codeOf(budget)]).toEqual([403, "board_access_required"]);
      const gatewayApproval = (await decide((await approval({ payload: { title: "Send email", source: "tool_gateway" } })).id, "approve")).res;
      expect([gatewayApproval.status, codeOf(gatewayApproval)]).toEqual([403, "board_access_required"]);
    } finally {
      await decisionPrioritization(w, false);
    }
  }, 120_000);

  it("A9c: the company check holds for SP as for P: another company's approval by its id, and a viewer's approval, are refused and nothing changes", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    // Another company B, with a pending plain approval of its own (P has no part in it).
    const other = await world();
    const [inB] = await ctx.db.insert(approvals).values({ companyId: other.companyId, type: "request_board_approval",
      requestedByAgentId: other.X, payload: { title: "Approve B's plan" } }).returning();
    const bBefore = await ctx.db.select().from(approvals).where(eq(approvals.id, inB!.id));
    const bActivityBefore = (await ctx.db.select({ id: activityLog.id }).from(activityLog)
      .where(eq(activityLog.companyId, other.companyId))).length;
    for (const verb of ["approve", "reject", "request-revision"]) {
      const res = await request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${inB!.id}/${verb}`)
        .send({ decisionNote: "From the other company." });
      expect([verb, res.status === 403 || res.status === 404]).toEqual([verb, true]);
    }
    expect(await ctx.db.select().from(approvals).where(eq(approvals.id, inB!.id))).toEqual(bBefore);
    expect((await ctx.db.select({ id: activityLog.id }).from(activityLog)
      .where(eq(activityLog.companyId, other.companyId))).length).toBe(bActivityBefore);

    // P as a viewer: P may not decide it himself, so SP may not decide it for him (the write gate of the person's
    // membership holds for the agent too). Nothing is written.
    await ctx.db.update(companyMemberships).set({ membershipRole: "viewer" }).where(and(
      eq(companyMemberships.companyId, w.companyId), eq(companyMemberships.principalId, w.P)));
    const [mine] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
      requestedByAgentId: w.X, payload: { title: "Approve while a viewer" } }).returning();
    for (const verb of ["approve", "reject", "request-revision"]) {
      const res = await request((await runFrom(w, w.SP, w.P, w.pChat, { role: "viewer" })).http)
        .post(`/api/approvals/${mine!.id}/${verb}`).send({ decisionNote: "Viewer." });
      expect([verb, res.status]).toEqual([verb, 403]);
    }
    expect((await ctx.db.select({ status: approvals.status, decidedAt: approvals.decidedAt })
      .from(approvals).where(eq(approvals.id, mine!.id)))[0]).toEqual({ status: "pending", decidedAt: null });
  }, 90_000);

  it("A10: a hire through its approval row stays a person's in this row (row 25c), so SP is refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const [hire] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "hire_agent",
      requestedByAgentId: w.X, payload: { name: "New helper" } }).returning();
    const res = await request((await runFrom(w, w.SP, w.P, w.pChat)).http).post(`/api/approvals/${hire!.id}/approve`).send({});
    expect([res.status, codeOf(res)]).toEqual([403, "board_access_required"]);
  }, 60_000);

  it("A11: a tool-action card for P is refused to SP as a governed action", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const tool = await card(w, { effectiveResolverPolicySource: "governed_action",
      payload: { ...CONFIRMATION, toolAction: { version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(),
        toolName: "send_email", toolDisplayName: "Send email", connectionId: null, applicationId: null, appDisplayName: null,
        risk: "write", previewMarkdown: "Send the launch note to the list.", argumentsSummaryJson: "{}",
        argumentsHash: "sha256:fixture", expiresAt: null } } });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, tool);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_governed_action_denied"]);
    // A repository grant's card on a blocked task (the accept that would resume it, ruling 95's first branch) is a
    // governed card: refused to SP as today, and the task stays blocked.
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch" }).returning();
    const blocked = await task(w, { status: "blocked", projectId: project!.id });
    const grant = await card(w, { issueId: blocked, continuationPolicy: "wake_assignee_on_accept",
      payload: { ...CONFIRMATION, supersedeOnUserComment: false,
        projectGitAuthorization: { version: 1, projectId: project!.id } } });
    const grantRes = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, grant);
    expect([grantRes.status, codeOf(grantRes)]).toEqual([403, "interaction_governed_action_denied"]);
    expect((await taskRow(blocked)).status).toBe("blocked");
  }, 60_000);

  it("A12: a card that reached P only by the 30-day escalation is not P's: refused to SP; P himself answers the unaddressed one", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const aged = new Date(Date.now() - 31 * 86_400_000);
    // Cards the Inbox treats as required (not deferrable), so that the 30-day escalation applies, each on a task of K's.
    const required = { createdAt: aged, updatedAt: aged, effectiveResolverPolicySource: "company_cap" };
    const kTask = () => task(w, { assigneeUserId: w.K, assigneeAgentId: null });
    const firstK = await card(w, { issueId: await kTask(), addresseeUserId: null, ...required });
    const toK = await card(w, { issueId: await kTask(), addresseeUserId: w.K, ...required });
    const inbox = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(inbox.status, inbox.text).toBe(200);
    const shown = (inbox.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id);
    expect(shown).toEqual(expect.arrayContaining([firstK.id, toK.id]));
    const refusedFirst = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, firstK);
    expect([refusedFirst.status, codeOf(refusedFirst)]).toEqual([403, "interaction_human_only"]);
    const refusedSecond = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, toK);
    expect([refusedSecond.status, codeOf(refusedSecond)]).toEqual([403, "interaction_human_only"]);
    const pHimself = await acceptCard(app(w.asP), firstK);
    expect(pHimself.status, pHimself.text).toBe(200);
    const pOnK = await acceptCard(app(w.asP), toK);
    expect([pOnK.status, codeOf(pOnK)]).toEqual([403, "interaction_addressee_mismatch"]);
  }, 60_000);

  it("A13: SP paused, SP's run low trust, and SP replaced as P's primary agent are each refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const confirmation = await card(w);
    await ctx.db.update(agents).set({ status: "paused" }).where(eq(agents.id, w.SP));
    expect((await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation)).status).toBe(403);
    await ctx.db.update(agents).set({ status: "idle", permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, w.SP));
    expect((await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation)).status).toBe(403);
    await ctx.db.update(agents).set({ permissions: {} }).where(eq(agents.id, w.SP));
    const other = await agent(w.companyId, "Pat's new agent");
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: other }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    const replaced = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([replaced.status, codeOf(replaced)]).toEqual([403, "interaction_human_only"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A14, A17: P's Inbox keeps the card until SP answers; then P's For you and decision history name SP, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const confirmation = await card(w);
    const before = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(before.status, before.text).toBe(200);
    expect((before.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).toContain(confirmation.id);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect(res.status, res.text).toBe(200);
    const after = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect((after.body.items as Array<{ subject: { id: string } }>).map(item => item.subject.id)).not.toContain(confirmation.id);
    expect(after.body.receipts).toEqual([expect.objectContaining({ sourceId: confirmation.id, outcome: "approved",
      actorUserId: null, actorAgentId: w.SP, actorAgentName: "Pat's agent" })]);
    const history = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention/history`);
    expect(history.status, history.text).toBe(200);
    const item = (history.body.items as Array<Record<string, unknown>>).find(row => row.sourceId === confirmation.id);
    expect(item).toMatchObject({ resolvedByAgentId: w.SP, resolvedByUserId: null, handledForUserId: w.P,
      resolvedForUserId: w.P, resolvedByAgentName: "Pat's agent", action: { outcome: "approved" } });
    const thread = await request(app(w.asP)).get(`/api/issues/${confirmation.issueId}/interactions`);
    expect(thread.body.find((row: { id: string }) => row.id === confirmation.id))
      .toMatchObject({ resolvedByAgentId: w.SP, resolvedForUserId: w.P, resolvedByUserId: null });
  }, 60_000);

  /**
   * A14k's marker. The step makes the receipt lookup fail with this text in the database error; the run's log is then
   * searched for it outside the test (repro-note): the server logs a fixed message and code, never the error's text.
   */
  const RECEIPT_FAULT_MARKER = "row25-receipt-fault-marker-5e1f";

  it("A14k: when the receipt lookup fails, SP's answer for P stands, and the log keeps a fixed message (the error's text is not logged)", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // A card addressed to P on a task in a project. The fresh audience of an addressed card is read only by the receipt
    // lookup on this path, and it reads the task's project. No route makes that read fail on demand, so a fault fixture
    // in this test's own database makes it fail, with the marker in the database's error.
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch" }).returning();
    const confirmation = await card(w, { issueId: await task(w, { projectId: project!.id }) });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const columns = (await ctx.db.execute(sql`select column_name from information_schema.columns
      where table_schema = current_schema() and table_name = 'projects' order by ordinal_position`) as unknown as Array<{ column_name: string }>)
      .map(row => row.column_name);
    await ctx.db.execute(sql.raw(`create function row25_receipt_fault() returns text language plpgsql volatile as $$
      begin raise exception '${RECEIPT_FAULT_MARKER}'; end $$`));
    await ctx.db.execute(sql.raw(`alter table projects rename to row25_projects_saved`));
    // Only the receipt lookup's own query (the audience read, which joins the task's parents as audience_parent_1) gets
    // the fault; every other read of the project, such as the route's trust check, reads it as stored.
    await ctx.db.execute(sql.raw(`create view projects as select ${columns.map(name => name === "decision_owner_user_id"
      ? `case when current_query() like '%audience_parent_1%' then row25_receipt_fault() else decision_owner_user_id end
        as decision_owner_user_id` : `"${name}"`).join(", ")} from row25_projects_saved`));
    let res: request.Response;
    try {
      res = await acceptCard(sp.http, confirmation);
    } finally {
      await ctx.db.execute(sql.raw(`drop view projects`));
      await ctx.db.execute(sql.raw(`alter table row25_projects_saved rename to projects`));
      await ctx.db.execute(sql.raw(`drop function row25_receipt_fault()`));
    }
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    const [logged] = await activityFor(w, "issue.thread_interaction_accepted");
    expect(logged!.details).toMatchObject({ answeredForUserId: w.P, receipt: { actorAgentId: w.SP, sourceId: confirmation.id } });
  }, 60_000);

  it("A15: the consent gate counts only a person's own acceptance or the verified relay, once, from a later run, and the action's own check still runs", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // SP may only suggest changes to X's profile: a change needs an accepted card that shows it (the consent gate).
    const [grant] = await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId,
      principalType: "agent", principalId: w.SP, permissionKey: "agents:suggest-changes", scope: null }).returning();
    const change = { ...CONFIRMATION, target: { type: "custom", key: `agent:${w.X}:profile`, label: "Asker's title" },
      detailsMarkdown: "```diff\n-title: Asker\n+title: Launch asker\n```" };
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    // Each card SP raises on its own task (plain confirmations on one task replace each other).
    const shown = (values: Record<string, unknown>) => card(w, { createdByAgentId: w.SP, sourceRunId: earlier.runId,
      payload: change, title: "Retitle the asker?", ...values });
    const retitle = async (title = "Launch asker") => request((await runFrom(w, w.SP, w.P, w.pChat)).http)
      .patch(`/api/agents/${w.X}`).send({ title });
    const accepted = { status: "accepted", resolvedAt: new Date() };
    // An agent accepted SP's card (where its policy let it): not consent.
    await shown({ ...accepted, resolvedByAgentId: w.W, result: { version: 1, outcome: "accepted" } });
    const byAgentAcceptance = await retitle();
    expect(byAgentAcceptance.status, byAgentAcceptance.text).toBe(403);
    // A fresh card that P accepts himself, signed in: the change is made once, from a later run, and refused again.
    const fresh = await shown({});
    expect((await acceptCard(app(w.asP), fresh)).status).toBe(200);
    const once = await retitle();
    expect(once.status, once.text).toBe(200);
    expect(once.body.title).toBe("Launch asker");
    expect((await retitle()).status).toBe(403);
    // An old-style relayed card, with no mark on the row but P's qualifying reply in result.commentId: counted.
    const oldRelayTask = await task(w);
    const relayedCard = await shown({ issueId: oldRelayTask, ...accepted, resolvedByAgentId: w.SP,
      resolvedByRunId: earlier.runId });
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: oldRelayTask,
      authorUserId: w.P, authorType: "user", body: "Yes, retitle it." }).returning();
    await ctx.db.update(issueThreadInteractions).set({ result: { version: 1, outcome: "accepted", commentId: reply!.id } })
      .where(eq(issueThreadInteractions.id, relayedCard.id));
    const relayed = await retitle("Launch asker 2");
    expect(relayed.status, relayed.text).toBe(200);
    // One whose comment fails the relay's test (written by K, not the bound person): refused.
    const failTask = await task(w);
    const failing = await shown({ issueId: failTask, ...accepted, resolvedByAgentId: w.SP, resolvedByRunId: earlier.runId });
    const [kReply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: failTask,
      authorUserId: w.K, authorType: "user", body: "Sure." }).returning();
    await ctx.db.update(issueThreadInteractions).set({ result: { version: 1, outcome: "accepted", commentId: kReply!.id } })
      .where(eq(issueThreadInteractions.id, failing.id));
    expect((await retitle("Launch asker 3")).status).toBe(403);
    // The action's own check still runs: without SP's suggest grant, P's fresh acceptance does not make the change.
    await ctx.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.id, grant!.id));
    const third = await shown({});
    expect((await acceptCard(app(w.asP), third)).status).toBe(200);
    expect((await retitle("Launch asker 4")).status).toBe(403);
  }, 60_000);

  it("A16: a card the asker marked own_click_required is refused to SP, and P answers it himself", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // X marks the card when it makes it, through the route.
    const x = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: w.xRun };
    const made = await request(app(x)).post(`/api/issues/${w.work}/interactions`).send({ kind: "request_confirmation",
      resolverPolicy: "human_only", addresseeUserId: w.P, ownClickRequired: true, sourceRunId: w.xRun,
      title: "Buy the domain?", payload: CONFIRMATION });
    expect(made.status, made.text).toBe(201);
    expect(made.body.ownClickRequired).toBe(true);
    const refused = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, w.work, made.body.id);
    expect([refused.status, codeOf(refused)]).toEqual([403, "own_click_required"]);
    const byP = await accept(app(w.asP), w.work, made.body.id);
    expect(byP.status, byP.text).toBe(200);
    expect(byP.body).toMatchObject({ status: "accepted", resolvedByUserId: w.P, resolvedForUserId: null });
  }, 60_000);

  it("A16b: the mark alone keeps every agent out, whatever policy the asker names; the person answers it", async () => {
    const w = await world();
    const x = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: w.xRun };
    const mark = async (extra: Record<string, unknown> = {}) => {
      const made = await request(app(x)).post(`/api/issues/${await task(w)}/interactions`).send({ kind: "request_confirmation",
        ownClickRequired: true, sourceRunId: w.xRun, title: "Buy the domain?", payload: CONFIRMATION, ...extra });
      expect(made.status, made.text).toBe(201);
      return made.body as { id: string; issueId: string; effectiveResolverPolicy: string };
    };
    const routine = await runFrom(w, w.SP, w.P, w.pChat, { initiating: { source: "automation", reason: "routine",
      requestedByActorType: "system", requestedByActorId: "routine", idempotencyKey: null } });
    const worker = await runFrom(w, w.W, w.P, w.pChat);
    const own = await runFrom(w, w.SP, w.P, w.pChat);
    const outcomes: unknown[][] = [];
    for (const [policy, extra] of [["no policy", {}], ["anyone", { resolverPolicy: "anyone" }]] as Array<[string, Record<string, unknown>]>) {
      for (const [who, http] of [["SP in a routine's run, switch off", routine.http], ["a worker", worker.http], ["the asker", app(x)],
        ["SP in P's chat turn, switch on", own.http]] as Array<[string, ReturnType<typeof app>]>) {
        const row = await mark(extra);
        expect((await switchFor(w, w.asP, who.endsWith("switch on"))).status).toBe(200);
        const res = await acceptCard(http, row);
        outcomes.push([policy, who, row.effectiveResolverPolicy, res.status, codeOf(res), await status(row.id)]);
      }
    }
    expect(outcomes.map(([, , ...rest]) => rest)).toEqual(outcomes.map(() => ["human_only", 403, "own_click_required", "pending"]));
    const last = await mark();
    const byP = await acceptCard(app(w.asP), last);
    expect(byP.status, byP.text).toBe(200);
    expect(byP.body).toMatchObject({ status: "accepted", resolvedByUserId: w.P });
    // An agent may not ask a question as human_only, but may mark it for the person's own click.
    const question = await request(app(x)).post(`/api/issues/${w.work}/interactions`).send({ kind: "ask_user_questions",
      ownClickRequired: true, sourceRunId: w.xRun, title: "Pick a color", payload: QUESTION });
    expect([question.status, question.body.effectiveResolverPolicy]).toEqual([201, "human_only"]);
  }, 90_000);

  it("A16c: the asker may not record P's chat reply on a marked card; the same request key with the mark added is a conflict", async () => {
    const w = await world();
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const raise = (key: string, extra: Record<string, unknown>) => request(earlier.http).post(`/api/issues/${w.pChat}/interactions`)
      .send({ kind: "request_confirmation", resolverPolicy: "human_only", idempotencyKey: key, sourceRunId: earlier.runId,
        title: "Buy the domain?", payload: CONFIRMATION, ...extra });
    const marked = await raise("domain", { ownClickRequired: true });
    expect(marked.status, marked.text).toBe(201);
    const again = await raise("domain", { ownClickRequired: true });
    expect([again.status, again.body.id]).toEqual([201, marked.body.id]);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      authorUserId: w.P, authorType: "user", body: "Hm, what does it cost?" }).returning();
    const relayed = await request(sp.http).post(`/api/issues/${w.pChat}/interactions/${marked.body.id}/resolve-from-comment`)
      .send({ commentId: reply!.id, decision: "accept" });
    expect([relayed.status, codeOf(relayed), await status(marked.body.id)]).toEqual([403, "own_click_required", "pending"]);
    expect((await acceptCard(app(w.asP), { id: marked.body.id, issueId: w.pChat })).status).toBe(200);
    // A card made without the mark is not handed back as if it had it.
    const plain = await raise("banner", {});
    expect(plain.status, plain.text).toBe(201);
    expect((await raise("banner", { ownClickRequired: true })).status).toBe(409);
  }, 60_000);

  /** An agent's read of P's Inbox (or `userId`'s) with `actor`; returns the status and the reason the read row records. */
  async function readInboxAs(w: World, actor: unknown, userId = w.P) {
    const before = new Set((await activityFor(w, "inbox.read_by_agent")).map(row => row.id));
    const res = await request(app(actor)).get(`/api/agents/me/inboxes/${userId}`);
    const added = (await activityFor(w, "inbox.read_by_agent")).filter(row => !before.has(row.id));
    expect(added.length).toBeLessThanOrEqual(1);
    return { status: res.status, reason: added[0] ? (added[0].details as { reason?: string }).reason ?? null : null };
  }
  /** `agentId`'s agent key, whose person is P, with no run. */
  const keyOf = (w: World, agentId: string) => ({ type: "agent", source: "agent_key", companyId: w.companyId, agentId,
    onBehalfOfUserId: w.P, onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] });
  /** P's own chat turn with `agentId` (origin A): a live run that P's message in P's chat with that agent started. */
  const turnOf = async (w: World, agentId = w.SP, chatId = w.pChat) => (await runFrom(w, agentId, w.P, chatId)).actor;
  /**
   * Runs of SP that P's own message in P's chat did not start, or that are no longer live: none is origin A. Each is a
   * live run of SP for P except the last, P's own chat turn after it has ended.
   */
  async function runsNotOriginA(w: World) {
    const assigned = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Sort my Inbox",
      status: "in_progress", assigneeAgentId: w.SP, createdByUserId: w.P }).returning())[0]!.id;
    const ended = await runFrom(w, w.SP, w.P, w.pChat);
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, ended.runId));
    return [
      ["a routine", (await runFrom(w, w.SP, w.P, w.pChat, { initiating: { source: "timer", reason: "routine_scheduled",
        requestedByActorType: "system", requestedByActorId: "routine-scheduler", idempotencyKey: `routine:${randomUUID()}` } })).actor],
      ["a monitor", (await runFrom(w, w.SP, w.P, w.pChat, { initiating: { source: "automation", reason: "issue_monitor_due",
        requestedByActorType: "system", requestedByActorId: "monitor", idempotencyKey: `monitor:${randomUUID()}` } })).actor],
      ["an assignment", (await runFrom(w, w.SP, w.P, assigned, { initiating: { source: "assignment", reason: "issue_assigned",
        requestedByActorType: "user", requestedByActorId: w.P, idempotencyKey: `assignment:${randomUUID()}` } })).actor],
      ["X's comment", (await runFrom(w, w.SP, w.P, w.pChat, { initiating: { requestedByActorType: "agent",
        requestedByActorId: w.X } })).actor],
      ["P's message joined by X's comment", (await runFrom(w, w.SP, w.P, w.pChat, { joined: [{ requestedByActorType: "agent",
        requestedByActorId: w.X, idempotencyKey: `comment:${randomUUID()}`, payload: { issueId: w.pChat } }] })).actor],
      ["SP's agent key with no run", keyOf(w, w.SP)],
      ["P's chat turn after it ended", ended.actor],
    ] as Array<[string, unknown]>;
  }

  it("A18: an admin's unscoped inbox:read grant is untouched by the switch and keeps its own reason, switch on or off, in P's chat turn or not", async () => {
    const w = await world();
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.SP, permissionKey: "inbox:read", scope: null, grantedByUserId: w.K });
    const grantsBefore = await inboxGrants(w);
    const byGrant = { status: 200, reason: "allow_explicit_grant" };
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual(grantsBefore);
    expect(await readInboxAs(w, keyOf(w, w.SP))).toEqual(byGrant);
    expect(await readInboxAs(w, await turnOf(w))).toEqual(byGrant);
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual(grantsBefore);
    expect(await readInboxAs(w, keyOf(w, w.SP))).toEqual(byGrant);
    expect(await readInboxAs(w, await turnOf(w))).toEqual(byGrant);
  }, 60_000);

  it("A18d: with no saved Inbox policy, the default-open read for the run's own person is as before: switch on or off, in P's chat turn or a routine's run", async () => {
    const w = await world();
    expect(await ctx.db.select().from(userInboxAgentPolicies).where(eq(userInboxAgentPolicies.userId, w.P))).toEqual([]);
    // A task in P's Inbox: P made it, and X works on it.
    const inbox = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const routine = { initiating: { source: "timer", reason: "routine_scheduled", requestedByActorType: "system",
      requestedByActorId: "routine-scheduler", idempotencyKey: `routine:${randomUUID()}` } };
    const results: unknown[] = [];
    for (const enabled of [true, false]) {
      // A build without the switch answers 404 here and keeps none: the reads below are the same either way.
      expect([200, 404]).toContain((await switchFor(w, w.asP, enabled)).status);
      for (const [label, start] of [["P's chat turn", {}], ["a routine's run", routine]] as const) {
        const run = await runFrom(w, w.SP, w.P, w.pChat, start as Parameters<typeof runFrom>[4]);
        const before = (await activityFor(w, "inbox.read_by_agent")).length;
        // P's own view, read by an agent whose run acts for P: no grant and no read record, as before.
        const mine = await request(run.http).get("/api/agents/me/inbox/mine").query({ userId: w.P });
        // The Inbox agent policy's default-open path for the run's own person (inbox:manage, allow_self).
        const archived = await request(run.http).post(`/api/issues/${inbox}/inbox-archive`).send({});
        const archivedRows = (await activityFor(w, "issue.inbox_archived")).filter(row => row.runId === run.runId);
        await request(run.http).delete(`/api/issues/${inbox}/inbox-archive`).send({});
        results.push({ enabled, label, mine: mine.status, listed: (mine.body as Array<{ id: string }>).some(row => row.id === inbox),
          readRows: (await activityFor(w, "inbox.read_by_agent")).length - before, archived: archived.status,
          archive: archivedRows.map(row => row.details) });
      }
    }
    const same = { mine: 200, listed: true, readRows: 0, archived: 200,
      archive: [{ userId: w.P, archivedAt: expect.any(String), targetResolvedFrom: "responsible_user", policyMode: "open" }] };
    expect(results).toEqual([
      { enabled: true, label: "P's chat turn", ...same }, { enabled: true, label: "a routine's run", ...same },
      { enabled: false, label: "P's chat turn", ...same }, { enabled: false, label: "a routine's run", ...same },
    ]);
  }, 90_000);

  it("A19: with P's switch on SP reads P's Inbox by the switch only in P's own chat turn; every other run or credential is refused; off, the turn is refused too, and a grant scoped to K keeps its own reason", async () => {
    const w = await world();
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.SP, permissionKey: "inbox:read", scope: { userId: w.K } });
    const refused = { status: 403, reason: null };
    expect(await readInboxAs(w, await turnOf(w))).toEqual(refused);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect(await inboxGrants(w)).toEqual([{ principal_id: w.SP, scope: { userId: w.K } }]);
    expect(await readInboxAs(w, await turnOf(w))).toEqual({ status: 200, reason: "allow_owner_switch" });
    for (const [label, actor] of await runsNotOriginA(w)) {
      expect([label, await readInboxAs(w, actor)]).toEqual([label, refused]);
    }
    expect(await readInboxAs(w, await turnOf(w), w.K)).toEqual({ status: 200, reason: "allow_explicit_grant" });
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    expect(await readInboxAs(w, await turnOf(w))).toEqual(refused);
    expect(await readInboxAs(w, await turnOf(w), w.K)).toEqual({ status: 200, reason: "allow_explicit_grant" });
    expect(await inboxGrants(w)).toEqual([{ principal_id: w.SP, scope: { userId: w.K } }]);
  }, 120_000);

  it("A20: SP replaced as P's primary agent while the switch is on: the new agent reads P's Inbox in its own chat turn only; SP is refused at once, even in P's chat turn; a restricted one is refused", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const next = await agent(w.companyId, "Pat's next agent");
    const nextChat = (await ctx.db.insert(issues).values({ companyId: w.companyId, title: "Pat and Pat's next agent",
      status: "in_progress", assigneeAgentId: next, conversationAgentId: next, conversationUserId: w.P,
      conversationState: "active", createdByUserId: w.P }).returning())[0]!.id;
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: next }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.P)));
    const refused = { status: 403, reason: null };
    expect(await readInboxAs(w, await turnOf(w, next, nextChat))).toEqual({ status: 200, reason: "allow_owner_switch" });
    expect(await readInboxAs(w, keyOf(w, next))).toEqual(refused);
    expect(await readInboxAs(w, await turnOf(w))).toEqual(refused);
    expect(await readInboxAs(w, keyOf(w, w.SP))).toEqual(refused);
    await ctx.db.update(agents).set({ permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, next));
    expect((await readInboxAs(w, await turnOf(w, next, nextChat))).status).toBe(403);
  }, 60_000);

  it("A21: in a fresh run SP answers P's cards on cap + 1 distinct tasks, the cap read from the instance; the answer past it is refused 429", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // Every card is from before P's message, however long the many answers take.
    const made = new Date(Date.now() - 60_000);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    // The first answer on another task: the instance records each cross-task answer of the run with its effective cap.
    const first = await acceptCard(sp.http, await card(w, { createdAt: made, updatedAt: made }));
    expect(first.status, first.text).toBe(200);
    const observed = (await activityFor(w, "issue.cross_issue_influence_observed")).filter(row => row.runId === sp.runId);
    expect(observed).toHaveLength(1);
    const cap = (observed[0]!.details as { cap?: unknown; mode?: unknown }).cap;
    expect((observed[0]!.details as { mode?: unknown }).mode).toBe("enforce");
    expect(Number.isInteger(cap) && (cap as number) > 0).toBe(true);
    const statuses: number[] = [first.status];
    let past: request.Response | null = null;
    for (let i = 1; i <= (cap as number); i += 1) {
      const res = await acceptCard(sp.http, await card(w, { createdAt: made, updatedAt: made }));
      if (i === cap) past = res;
      else statuses.push(res.status);
    }
    expect(statuses).toEqual(Array(cap as number).fill(200));
    expect(past!.status, past!.text).toBe(429);
    expect(past!.body.details).toMatchObject({ cap, count: (cap as number) + 1 });
  }, 180_000);

  it("A22: one agent that is the primary agent of both P and K is refused K's card in a run for P", async () => {
    const w = await world();
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: w.SP }).where(and(
      eq(userCompanyPreferences.companyId, w.companyId), eq(userCompanyPreferences.userId, w.K)));
    await switchFor(w, w.asP, true);
    await switchFor(w, w.asK, true);
    const kCard = await card(w, { addresseeUserId: w.K });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, kCard);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(kCard.id)).toBe("pending");
  }, 60_000);

  it("A23: an admin sets P's inbox policy to open while P's switch is off: the refusal of A2 is unchanged", async () => {
    const w = await world();
    await ctx.db.insert(userInboxAgentPolicies).values({ companyId: w.companyId, userId: w.P, mode: "open" });
    const confirmation = await card(w);
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  /**
   * A task `agentId` makes through the issues route in a run of its own for `who` (as a run woken by `who`'s work is):
   * the server sets the task's responsible member from the run. The task is the agent's own, with no person assigned
   * (in the backlog, so the route queues no run of its own).
   */
  async function taskFor(w: World, agentId: string, who: string) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId, status: "running",
      invocationSource: "assignment", issueId: w.work, startedAt: new Date(), responsibleUserId: who,
      contextSnapshot: { issueId: w.work } });
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId, runId, onBehalfOfUserId: who,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: who === w.P ? "owner" : "member", status: "active" }] };
    const made = await request(app(actor)).post(`/api/companies/${w.companyId}/issues`)
      .send({ title: "Check the launch note", status: "backlog", assigneeAgentId: agentId });
    expect(made.status, made.text).toBe(201);
    expect(made.body).toMatchObject({ responsibleUserId: who, createdByAgentId: agentId, assigneeUserId: null });
    return { issueId: made.body.id as string, runId, http: app(actor) };
  }

  /** The card's audience in the signed-in person's For you list, as the Inbox computes it. */
  const inboxAudience = async (w: World, actor: unknown, cardId: string) => {
    const feed = await request(app(actor)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
    expect(feed.status, feed.text).toBe(200);
    return (feed.body.items as Array<{ subject: { id: string }; audience: unknown }>).find(item => item.subject.id === cardId)?.audience;
  };

  it("A24a: an unaddressed card on a task P is responsible for is P's by `responsible`: SP answers it, for P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forP = await taskFor(w, w.X, w.P);
    const confirmation = await card(w, { issueId: forP.issueId, addresseeUserId: null, sourceRunId: forP.runId });
    expect(await inboxAudience(w, w.asP, confirmation.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await acceptCard(sp.http, confirmation);
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    expect(await resolvedFor(confirmation.id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: sp.runId,
      resolved_by_user_id: null, resolved_for_user_id: w.P });
    const [logged] = await activityFor(w, "issue.thread_interaction_accepted");
    expect(logged!.details).toMatchObject({ answeredForUserId: w.P, originCommentId: sp.commentId,
      resolverAuthorizationReason: "allow_owner_primary_agent", ownerAudienceReason: "responsible", handledForUserId: w.P });
  }, 60_000);

  it("A24b: the same card with P's switch turned off is refused with delegation_not_enabled and stays pending", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    expect((await switchFor(w, w.asP, false)).status).toBe(200);
    const forP = await taskFor(w, w.X, w.P);
    const confirmation = await card(w, { issueId: forP.issueId, addresseeUserId: null, sourceRunId: forP.runId });
    expect(await inboxAudience(w, w.asP, confirmation.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "delegation_not_enabled"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A24c: a card on a task K is responsible for is K's: refused to SP with today's code, and stays pending", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const forK = await taskFor(w, w.X, w.K);
    const confirmation = await card(w, { issueId: forK.issueId, addresseeUserId: null, sourceRunId: forK.runId });
    expect(await inboxAudience(w, w.asK, confirmation.id)).toEqual({ kind: "user", userId: w.K, reason: "responsible" });
    const res = await acceptCard((await runFrom(w, w.SP, w.P, w.pChat)).http, confirmation);
    expect([res.status, codeOf(res)]).toEqual([403, "interaction_human_only"]);
    expect(await status(confirmation.id)).toBe("pending");
  }, 60_000);

  it("A24d: SP raises a card on a task P is responsible for; SP may not answer it (card_raised_by_owner_agent)", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // SP, in a run for P, makes its own task (responsible P) and raises a plain human-only confirmation there.
    const own = await taskFor(w, w.SP, w.P);
    const made = await request(own.http).post(`/api/issues/${own.issueId}/interactions`).send({ kind: "request_confirmation",
      resolverPolicy: "human_only", sourceRunId: own.runId, title: "Ship the draft?", payload: CONFIRMATION });
    expect(made.status, made.text).toBe(201);
    expect(made.body).toMatchObject({ createdByAgentId: w.SP, addresseeUserId: null });
    expect(await inboxAudience(w, w.asP, made.body.id)).toEqual({ kind: "user", userId: w.P, reason: "responsible" });
    const res = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, own.issueId, made.body.id);
    expect([res.status, codeOf(res)]).toEqual([403, "card_raised_by_owner_agent"]);
    expect(await status(made.body.id)).toBe("pending");
  }, 60_000);

  it("A25: a card with two authors: P answers one item signed in and SP another; each item reads its own author, and the card's own fields read as completion wrote them", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await decisionPrioritization(w, true);
    try {
      const items = [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }];
      // X's own run on the task has set its responsible person, as every run on a task does.
      const reviewCard = async (title: string) => card(w, { kind: "request_item_verdicts", title, issueId: await task(w, { responsibleUserId: w.P }),
        payload: { version: 1, prompt: "Review each section", items, verdicts: ["approve", "reject"], requireReasonOn: ["reject"] } });
      const verdict = (http: ReturnType<typeof app>, row: { issueId: string; id: string }, id: string) =>
        request(http).post(`/api/issues/${row.issueId}/interactions/${row.id}/verdicts`).send({ verdicts: [{ id, verdict: "approve" }] });
      // First card: P gives the first item's verdict, signed in; SP gives the second, which completes the card, for P.
      const first = await reviewCard("Review the launch note");
      const byP = await verdict(app(w.asP), first, "intro");
      expect(byP.status, byP.text).toBe(200);
      expect(byP.body.status).toBe("pending");
      const sp1 = await runFrom(w, w.SP, w.P, w.pChat);
      const completedBySP = await verdict(sp1.http, first, "pricing");
      expect(completedBySP.status, completedBySP.text).toBe(200);
      // Second card: SP gives the first item's verdict, for P; P gives the second, signed in, and completes it.
      const second = await reviewCard("Review the pricing note");
      const sp2 = await runFrom(w, w.SP, w.P, w.pChat);
      expect((await verdict(sp2.http, second, "intro")).status).toBe(200);
      const completedByP = await verdict(app(w.asP), second, "pricing");
      expect(completedByP.status, completedByP.text).toBe(200);

      // The readback, through the task's thread as P.
      const thread = async (row: { issueId: string; id: string }) => ((await request(app(w.asP))
        .get(`/api/issues/${row.issueId}/interactions`)).body as Array<Record<string, any>>).find(card => card.id === row.id)!;
      const itemOf = (card: Record<string, any>, id: string) => (card.result.items as Array<Record<string, unknown>>)
        .find(item => item.id === id)!;
      const one = await thread(first);
      expect(one).toMatchObject({ status: "answered", resolvedByAgentId: w.SP, resolvedByRunId: sp1.runId,
        resolvedByUserId: null, resolvedForUserId: w.P, result: { complete: true } });
      expect(itemOf(one, "intro")).toMatchObject({ resolvedByUserId: w.P });
      expect(itemOf(one, "intro").resolvedByAgentId).toBeUndefined();
      expect(itemOf(one, "intro").resolvedForUserId).toBeUndefined();
      expect(itemOf(one, "pricing")).toMatchObject({ resolvedByAgentId: w.SP, resolvedByRunId: sp1.runId, resolvedForUserId: w.P });
      expect(itemOf(one, "pricing").resolvedByUserId).toBeUndefined();
      const two = await thread(second);
      expect(two).toMatchObject({ status: "answered", resolvedByUserId: w.P, resolvedByAgentId: null, resolvedByRunId: null,
        resolvedForUserId: null, result: { complete: true } });
      expect(itemOf(two, "intro")).toMatchObject({ resolvedByAgentId: w.SP, resolvedByRunId: sp2.runId, resolvedForUserId: w.P });
      expect(itemOf(two, "pricing")).toMatchObject({ resolvedByUserId: w.P });
      expect(itemOf(two, "pricing").resolvedForUserId).toBeUndefined();

      // The completed review's records: P's decision history names SP, for P, on the first card and P on the second;
      // P's For you has the receipt of the first (an answer for him), none for his own second.
      const history = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention/history`);
      expect(history.status, history.text).toBe(200);
      const historyOf = (id: string) => (history.body.items as Array<Record<string, unknown>>).find(row => row.sourceId === id);
      expect(historyOf(first.id)).toMatchObject({ resolvedByAgentId: w.SP, resolvedByUserId: null, resolvedForUserId: w.P,
        resolvedByAgentName: "Pat's agent" });
      expect(historyOf(second.id)).toMatchObject({ resolvedByUserId: w.P, resolvedByAgentId: null });
      const feed = await request(app(w.asP)).get(`/api/companies/${w.companyId}/attention`).query({ view: "mine" });
      expect((feed.body.receipts as Array<Record<string, unknown>>).filter(row => row.sourceId === first.id || row.sourceId === second.id))
        .toEqual([expect.objectContaining({ sourceId: first.id, outcome: "answered", actorUserId: null, actorAgentId: w.SP })]);
      const [completion] = (await activityFor(w, "issue.thread_interaction_item_verdicts_submitted"))
        .filter(row => (row.details as Record<string, unknown>).interactionId === first.id && (row.details as Record<string, unknown>).complete === true);
      expect(completion).toMatchObject({ actorType: "agent", actorId: w.SP, runId: sp1.runId,
        details: { answeredForUserId: w.P, handledForUserId: w.P } });
      // No behaviour row names P for the card SP completed; P's own completion writes his (the control).
      await expect.poll(async () => (await behaviourRows(w)).filter(row => row.sourceId === second.id), { timeout: 10_000 })
        .toEqual([{ userId: w.P, sourceId: second.id, action: "resolved" }]);
      expect((await behaviourRows(w)).filter(row => row.sourceId === first.id)).toEqual([]);
    } finally {
      await decisionPrioritization(w, false);
    }
  }, 90_000);

  it("A26: SP's verdict on a native completion review for P is refused by the acting run's own assignment check, under the lock", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // The review card as the native status committer writes it for a person reviewer (bind_reviewer): a human-only
    // confirmation addressed to P, made by the worker's run, its target the completion decision; the task in review.
    const workerRun = randomUUID();
    const reviewTask = await task(w, { status: "in_review", assigneeAgentId: w.W, createdByAgentId: null, createdByUserId: w.P });
    await ctx.db.insert(heartbeatRuns).values({ id: workerRun, companyId: w.companyId, agentId: w.W, status: "succeeded",
      invocationSource: "assignment", issueId: reviewTask, startedAt: new Date(), contextSnapshot: { issueId: reviewTask } });
    const decisionId = randomUUID();
    const review = await card(w, { issueId: reviewTask, createdByAgentId: w.W, sourceRunId: workerRun, title: "Review requested",
      idempotencyKey: `native-review:${decisionId}`, payload: { version: 1, prompt: "Is the launch note done?",
        detailsMarkdown: null, acceptLabel: "Approve completion", rejectLabel: "Continue work", allowDeclineReason: true,
        rejectRequiresReason: true, supersedeOnUserComment: false,
        target: { type: "custom", key: "native_completion_review", revisionId: decisionId, label: "Completion decision" } } });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const res = await acceptCard(sp.http, review);
    expect([res.status, res.body.error]).toEqual([409, "This completion review is no longer current or assigned to this agent."]);
    expect(await status(review.id)).toBe("pending");
    expect((await taskRow(reviewTask)).status).toBe("in_review");
    expect(await acceptTaskUpdates(w, reviewTask)).toEqual([]);
  }, 60_000);

  /**
   * The connected app of A27: a small MCP server on this box (the stateless protocol of 2026-07-28) with one tool that
   * asks the person a question in a form before it files a ticket. It records every call it gets.
   */
  async function ticketDesk() {
    const calls: Array<Record<string, any>> = [];
    const server = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      const send = (status: number, body: unknown) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(body));
      };
      if (req.method !== "POST") return send(404, {});
      const body = JSON.parse(raw || "{}");
      const reply = (result: Record<string, unknown>) => send(200, { jsonrpc: "2.0", id: body.id, result: { resultType: "complete", ...result } });
      if (body.params?._meta?.["io.modelcontextprotocol/protocolVersion"] !== "2026-07-28") {
        return send(400, { jsonrpc: "2.0", id: body.id ?? null, error: { code: -32020, message: "protocol version metadata required" } });
      }
      if (body.method === "server/discover") return reply({ supportedVersions: ["2026-07-28"], capabilities: { tools: {} } });
      if (body.method === "tools/list") {
        return reply({ tools: [{ name: "file_ticket", description: "File a ticket", inputSchema: { type: "object", properties: {} },
          annotations: { readOnlyHint: true } }] });
      }
      if (body.method !== "tools/call") return send(200, { jsonrpc: "2.0", id: body.id, error: { code: -32601, message: "Method not found" } });
      calls.push(body.params);
      if (body.params.inputResponses) {
        return reply({ content: [{ type: "text", text: JSON.stringify(body.params.inputResponses) }] });
      }
      return reply({ resultType: "input_required", requestState: "ticket-1", inputRequests: { team: { method: "elicitation/create",
        params: { mode: "form", message: "Which team should get the ticket?", requestedSchema: { type: "object",
          properties: { team: { type: "string", title: "Team", enum: ["ops", "eng"] } }, required: ["team"] } } } } });
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", () => resolve()));
    const { port } = server.address() as AddressInfo;
    return { url: `http://127.0.0.1:${port}/mcp`, calls,
      close: () => new Promise<void>(resolve => server.close(() => resolve())) };
  }

  it("A27: a connected app's question for P stays P's: SP is refused (app_question_his_own); P answers it and the app gets P's answer", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const desk = await ticketDesk();
    try {
      // P connects the app for the company's agents, signed in, through the connection routes.
      const connected = await request(app(w.asP)).post(`/api/companies/${w.companyId}/tools/apps/connect`)
        .send({ link: desk.url, name: "Ticket desk" });
      expect(connected.status, connected.text).toBe(201);
      const finished = await request(app(w.asP)).post(`/api/companies/${w.companyId}/tools/apps/${connected.body.connectionId}/finish`)
        .send({ enabledCatalogEntryIds: (connected.body.catalog as Array<{ id: string }>).map(entry => entry.id),
          askFirstCatalogEntryIds: [], access: "all_agents" });
      expect(finished.status, finished.text).toBe(200);
      // X works on a task P made; in its run it calls the app's tool through the gateway's own routes.
      const pTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
      const xRun = randomUUID();
      await ctx.db.insert(heartbeatRuns).values({ id: xRun, companyId: w.companyId, agentId: w.X, status: "running",
        invocationSource: "assignment", issueId: pTask, startedAt: new Date(), contextSnapshot: { issueId: pTask } });
      const x = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: xRun });
      const session = await request(x).post("/api/tool-gateway/sessions").send({ issueId: pTask });
      expect(session.status, session.text).toBe(201);
      const tools = await request(x).get("/api/tool-gateway/tools").set("x-paperclip-tool-gateway-token", session.body.token);
      expect(tools.status, tools.text).toBe(200);
      const tool = (tools.body as Array<{ name: string }>).map(entry => entry.name).find(name => name.endsWith(":file-ticket"));
      expect(tool).toBeTruthy();
      const callTool = () => request(x).post("/api/tool-gateway/tools/call").set("x-paperclip-tool-gateway-token", session.body.token)
        .send({ tool, parameters: {} });
      const asked = await callTool();
      expect([asked.status, asked.body.reasonCode]).toEqual([409, "elicitation_required"]);
      // The gateway's card, and its stored link: the question round keeps the card's key.
      const [question] = await ctx.db.select().from(issueThreadInteractions).where(and(
        eq(issueThreadInteractions.companyId, w.companyId), eq(issueThreadInteractions.issueId, pTask),
        eq(issueThreadInteractions.kind, "ask_user_questions")));
      expect(question).toMatchObject({ status: "pending", requestedResolverPolicy: "human_only", createdByAgentId: w.X,
        title: "Ticket desk needs your input" });
      const [round] = await ctx.db.select().from(toolMcpElicitations).where(eq(toolMcpElicitations.issueId, pTask));
      expect(round!.questions.map(entry => entry.cardKey)).toEqual([question!.idempotencyKey]);
      // It is P's: P's For you lists it, by `instigator`.
      expect(await inboxAudience(w, w.asP, question!.id)).toEqual({ kind: "user", userId: w.P, reason: "instigator" });

      // SP, from P's own message, may not answer it for him.
      const sp = await runFrom(w, w.SP, w.P, w.pChat);
      const answer = { answers: [{ questionId: "team", optionIds: ["choice_2"] }] };
      const refused = await request(sp.http).post(`/api/issues/${pTask}/interactions/${question!.id}/respond`).send(answer);
      expect([refused.status, codeOf(refused)]).toEqual([403, "app_question_his_own"]);
      expect(await status(question!.id)).toBe("pending");
      expect(desk.calls).toHaveLength(1);

      // P answers it himself, signed in; X's repeated call sends P's answer to the app.
      const byP = await request(app(w.asP)).post(`/api/issues/${pTask}/interactions/${question!.id}/respond`).send(answer);
      expect(byP.status, byP.text).toBe(200);
      expect(byP.body).toMatchObject({ status: "answered", resolvedByUserId: w.P, resolvedForUserId: null });
      const done = await callTool();
      expect(done.status, done.text).toBe(200);
      expect(desk.calls[1]).toMatchObject({ requestState: "ticket-1", inputResponses: { team: { action: "accept", content: { team: "eng" } } } });
    } finally {
      await desk.close();
    }
  }, 90_000);

  /** The payload of a card that asks P to agree to a change of what `key` names, with the change shown. */
  const consentTo = (key: string) => ({ ...CONFIRMATION, prompt: "Make this change?", acceptLabel: "Make it", rejectLabel: "Keep it",
    target: { type: "custom", key, label: "The change" }, detailsMarkdown: "```diff\n-title: Worker\n+title: Lead worker\n```" });

  it("A28: a card that asks P to consent to a change of another agent stays P's: SP's accept and reject are refused; P accepts it and the change is made once", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // X may only suggest changes to another agent: a change needs an accepted card that shows it (the consent gate).
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.X, permissionKey: "agents:suggest-changes", scope: null });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const forms: Record<string, () => ReturnType<typeof card>> = {
      addressed: () => card(w, { payload: consentTo(`agent:${w.W}:profile`) }),
      // Not addressed, on a task P made: P's by the fresh audience (`instigator`).
      unaddressed: async () => card(w, { payload: consentTo(`agent:${w.W}:instructions`), addresseeUserId: null,
        issueId: await task(w, { createdByAgentId: null, createdByUserId: w.P }) }),
      "old key name": () => card(w, { payload: consentTo(`reflection-coach:agent-description:${w.W}`) }),
    };
    const outcomes: unknown[][] = [];
    let refused: Awaited<ReturnType<typeof card>> | null = null;
    for (const [form, make] of Object.entries(forms)) {
      for (const verb of ["accept", "reject"]) {
        const row = await make();
        const res = await request(sp.http).post(`/api/issues/${row.issueId}/interactions/${row.id}/${verb}`).send({});
        outcomes.push([form, verb, res.status, codeOf(res), await status(row.id)]);
        refused ??= row;
      }
    }
    expect(outcomes).toEqual(Object.keys(forms).flatMap(form => ["accept", "reject"].map(verb =>
      [form, verb, 403, "change_consent_his_own", "pending"])));
    // X's change in a later run of its own: refused while the card waits, made once after P accepts the same card himself.
    const retitle = async (title: string) => {
      const runId = randomUUID();
      await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running",
        invocationSource: "assignment", issueId: w.work, startedAt: new Date(), contextSnapshot: { issueId: w.work } });
      return request(app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId }))
        .patch(`/api/agents/${w.W}`).send({ title });
    };
    expect((await retitle("Lead worker")).status).toBe(403);
    const byP = await acceptCard(app(w.asP), refused!);
    expect(byP.status, byP.text).toBe(200);
    expect(byP.body).toMatchObject({ status: "accepted", resolvedByUserId: w.P, resolvedForUserId: null });
    const changed = await retitle("Lead worker");
    expect(changed.status, changed.text).toBe(200);
    expect(changed.body.title).toBe("Lead worker");
    expect((await retitle("Lead worker again")).status).toBe(403);
  }, 90_000);

  it("A28k: every key the consent gate knows is refused to SP, old names too; an ordinary confirmation is not", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const id = randomUUID();
    const keys = [`agent:${id}:instructions`, `agent:${id}:profile`, `skill:${id}`, "skill-slug:launch-notes",
      "skill-import:https://example.test/skills/launch-notes", "skills:scan-projects",
      `reflection-coach:agent-instructions:${id}`, `reflection-coach:agent-description:${id}`,
      `reflection-coach:company-skill:${id}`, "reflection-coach:company-skill-slug:launch-notes",
      "reflection-coach:company-skill-import:launch-notes", "reflection-coach:company-skill-catalog:launch-notes",
      "reflection-coach:company-skills:scan-projects"];
    const outcomes: unknown[][] = [];
    for (const key of keys) {
      const row = await card(w, { payload: consentTo(key) });
      const res = await acceptCard(sp.http, row);
      outcomes.push([key, res.status, codeOf(res), await status(row.id)]);
    }
    expect(outcomes).toEqual(keys.map(key => [key, 403, "change_consent_his_own", "pending"]));
    // Ordinary confirmations: one with no target, and one whose own target is not a change the gate guards.
    for (const payload of [CONFIRMATION, consentTo("launch-note:draft-2")]) {
      const row = await card(w, { payload });
      const res = await acceptCard(sp.http, row);
      expect(res.status, res.text).toBe(200);
      expect(res.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
    }
  }, 90_000);

  it("A28r: P's own reply in the chat, recorded by the relay on SP's card, is still P's consent: the change is made once", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.insert(principalPermissionGrants).values({ companyId: w.companyId, principalType: "agent",
      principalId: w.SP, permissionKey: "agents:suggest-changes", scope: null });
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    const own = await card(w, { issueId: w.pChat, createdByAgentId: w.SP, sourceRunId: earlier.runId,
      payload: consentTo(`agent:${w.W}:profile`) });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
    const [reply] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      authorUserId: w.P, authorType: "user", body: "Yes, make the change." }).returning();
    const relayed = await request(sp.http).post(`/api/issues/${w.pChat}/interactions/${own.id}/resolve-from-comment`)
      .send({ commentId: reply!.id, decision: "accept" });
    expect(relayed.status, relayed.text).toBe(200);
    const change = () => request(sp.http).patch(`/api/agents/${w.W}`).send({ title: "Lead worker" });
    const changed = await change();
    expect(changed.status, changed.text).toBe(200);
    expect((await change()).status).toBe(403);
  }, 60_000);

  /** A card or an approval that X raises through the routes, so that the server records whose it is. */
  function raising(w: World, runId = w.xRun) {
    const x = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId });
    const card = async (issueId: string, extra: Record<string, unknown> = {}) => {
      const made = await request(x).post(`/api/issues/${issueId}/interactions`).send({ kind: "request_confirmation",
        resolverPolicy: "human_only", sourceRunId: runId, title: "Ship the draft?", payload: CONFIRMATION, ...extra });
      expect(made.status, made.text).toBe(201);
      return made.body as { id: string; issueId: string };
    };
    const approval = async (issueIds: string[], payload: Record<string, unknown> = { title: "Order the banner" }) => {
      const made = await request(x).post(`/api/companies/${w.companyId}/approvals`)
        .send({ type: "request_board_approval", payload, ...(issueIds.length > 0 ? { issueIds } : {}) });
      expect(made.status, made.text).toBe(201);
      return made.body as { id: string };
    };
    return { x, card, approval };
  }
  /** Nobody's agent works on the task, so another agent may change it. */
  const FREE = { status: "todo", assigneeAgentId: null };
  const madeBy = (userId: string) => ({ ...FREE, createdByAgentId: null, createdByUserId: userId });
  const change = async (http: ReturnType<typeof app>, issueId: string, body: Record<string, unknown>) => {
    const res = await request(http).patch(`/api/issues/${issueId}`).send(body);
    expect(res.status, res.text).toBe(200);
    // The inner count that this change raises is in no part of the answer, its list of changes included.
    expect(res.body.changes).toEqual(expect.any(Object));
    expect(res.text).not.toMatch(/owner_?change|change_?count/i);
  };
  const answerOf = (res: request.Response) => [res.status, codeOf(res) ?? null];
  const approve = async (http: ReturnType<typeof app>, id: string) => answerOf(await request(http).post(`/api/approvals/${id}/approve`).send({}));
  const NOT_THEIRS = [403, "not_recorded_as_theirs"];
  const NEWER = [403, "newer_than_their_message"];
  const AGAIN = [403, "person_wrote_again"];
  /** What P himself then sees: the card or approval is still pending. */
  const approvalStatus = async (id: string) => (await ctx.db.select({ status: approvals.status }).from(approvals).where(eq(approvals.id, id)))[0]!.status;

  it("A29: a card that was another person's or the company's when it was made stays theirs, whoever moves its task to P", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const [pProject] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Pat's project", decisionOwnerUserId: w.P } as never).returning();
    const pParent = await task(w, madeBy(w.P));
    const roads: Array<[string, Record<string, unknown>, Record<string, unknown>]> = [
      ["K is the assignee, assigned to P", { ...FREE, assigneeUserId: w.K }, { assigneeUserId: w.P }],
      ["K made the task, assigned to P", madeBy(w.K), { assigneeUserId: w.P }],
      ["P made the task, K's assignment cleared", { ...madeBy(w.P), assigneeUserId: w.K }, { assigneeUserId: null }],
      ["the company's, assigned to P", FREE, { assigneeUserId: w.P }],
      ["the company's, moved to P's project", FREE, { projectId: pProject!.id }],
      ["the company's, put under P's task", FREE, { parentId: pParent }],
    ];
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const worker = await runFrom(w, w.W, w.P, w.pChat);
    const outcomes: unknown[][] = [];
    for (const [road, values, move] of roads) {
      for (const [who, http] of [["SP", sp.http], ["another agent", worker.http]] as Array<[string, ReturnType<typeof app>]>) {
        const row = await raise(await task(w, values));
        const before = answerOf(await acceptCard(sp.http, row));
        await change(http, row.issueId, move);
        // It is P's now by the fresh audience, and it was not when it was made.
        outcomes.push([road, who, before, answerOf(await acceptCard(sp.http, row)), await status(row.id)]);
      }
    }
    expect(outcomes).toEqual(roads.flatMap(([road]) => ["SP", "another agent"].map(who =>
      [road, who, [403, "interaction_human_only"], NOT_THEIRS, "pending"])));
  }, 180_000);

  it("A29b: P's own card is answered while its task stays as it was; moved away and back it is refused, addressed or not", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    for (const extra of [{}, { addresseeUserId: w.P }]) {
      // The same assignee written again, a new title and another status are no change of whose task it is.
      const kept = await raise(await task(w, { ...FREE, assigneeUserId: w.P }), extra);
      await change(sp.http, kept.issueId, { assigneeUserId: w.P, title: "Launch step, renamed", priority: "high" });
      const answered = await acceptCard((await nextTurn(w)).http, kept);
      expect(answered.status, answered.text).toBe(200);
      expect(answered.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
      // P gives the task to K; P's agent takes it back.
      const moved = await raise(await task(w, { ...FREE, assigneeUserId: w.P }), extra);
      await change(app(w.asP), moved.issueId, { assigneeUserId: w.K });
      await change(sp.http, moved.issueId, { assigneeUserId: w.P });
      expect([answerOf(await acceptCard(sp.http, moved)), await status(moved.id)]).toEqual([NOT_THEIRS, "pending"]);
      const byP = await acceptCard(app(w.asP), moved);
      expect(byP.status, byP.text).toBe(200);
    }
  }, 90_000);

  it("A29n: a task's changes are counted in a table of their own: the first one counts, one that is rolled back does not, and a count goes only with its task", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const counts = async (issueId: string) => (await ctx.db.select({ count: issueOwnerChanges.changeCount }).from(issueOwnerChanges)
      .where(and(eq(issueOwnerChanges.companyId, w.companyId), eq(issueOwnerChanges.issueId, issueId)))).map(row => row.count);
    const project = async () => (await ctx.db.insert(projects)
      .values({ companyId: w.companyId, name: `Launch ${randomUUID().slice(0, 8)}` }).returning())[0]!.id;

    // The first change a task ever has. It stays P's by its assignee, and the card's record no longer holds.
    const first = await raise(await task(w, { ...FREE, assigneeUserId: w.P }));
    expect(await counts(first.issueId)).toEqual([]);
    await change(sp.http, first.issueId, { projectId: await project() });
    expect([await counts(first.issueId), answerOf(await acceptCard(sp.http, first)), await status(first.id)]).toEqual([[1], NOT_THEIRS, "pending"]);

    // There and back is two changes.
    await change(app(w.asP), first.issueId, { assigneeUserId: w.K });
    await change(app(w.asK), first.issueId, { assigneeUserId: w.P });
    expect(await counts(first.issueId)).toEqual([3]);

    // A change whose transaction is rolled back never happened: the card is still P's agent's to answer.
    const kept = await raise(await task(w, { ...FREE, assigneeUserId: w.P }));
    await expect(ctx.db.transaction(async tx => {
      await tx.update(issues).set({ assigneeUserId: w.K }).where(eq(issues.id, kept.issueId));
      throw new Error("rolled back");
    })).rejects.toThrow("rolled back");
    expect(await counts(kept.issueId)).toEqual([]);
    expect((await acceptCard((await nextTurn(w)).http, kept)).status).toBe(200);

    // A channel that is deleted takes its tasks out of it, by the database's own rule: that is a change of the task too.
    const [closed] = await ctx.db.insert(channels).values({ companyId: w.companyId, path: "closed", visibility: "private" }).returning();
    await ctx.db.insert(channelAccessMembers).values(([["user", w.P], ["agent", w.SP], ["agent", w.X]] as const).map(([subjectType, subjectId]) =>
      ({ companyId: w.companyId, channelId: closed!.id, subjectType, subjectId })));
    const inChannel = await raise(await task(w, { ...FREE, assigneeUserId: w.P, channelId: closed!.id, scope: "channel" }));
    await ctx.db.delete(channels).where(eq(channels.id, closed!.id));
    expect([await counts(inChannel.issueId), answerOf(await acceptCard(sp.http, inChannel))]).toEqual([[1], NOT_THEIRS]);

    // A task's count goes with the task, and the rest stay.
    const gone = await request(app(w.asP)).delete(`/api/issues/${inChannel.issueId}`);
    expect(gone.status, gone.text).toBe(200);
    expect([await counts(inChannel.issueId), await counts(first.issueId)]).toEqual([[], [3]]);
    // So do the records of a card and of an approval: with the task and its card, and with the approval.
    const recorded = async (companyId: string) => (await ctx.db.select({ card: ownerAnswerRecords.interactionId, approval: ownerAnswerRecords.approvalId })
      .from(ownerAnswerRecords).where(eq(ownerAnswerRecords.companyId, companyId)));
    const { approval: raiseApproval } = raising(w);
    const last = await raise(await task(w, { ...FREE, assigneeUserId: w.P }));
    const asked = await raiseApproval([last.issueId]);
    expect(await recorded(w.companyId)).toEqual(expect.arrayContaining([{ card: last.id, approval: null }, { card: null, approval: asked.id }]));
    expect((await request(app(w.asP)).delete(`/api/issues/${last.issueId}`)).status).toBe(200);
    await ctx.db.delete(approvals).where(eq(approvals.id, asked.id));
    expect((await recorded(w.companyId)).filter(row => row.card === last.id || row.approval === asked.id)).toEqual([]);
    // A company whose tasks have counts is deleted whole (one with no saved runs: with them the server keeps a company).
    const other = await seedCompanyWithBoardAccess(ctx.db, "OX");
    const [moved] = await ctx.db.insert(issues).values({ companyId: other.companyId, title: "Launch step" }).returning();
    await ctx.db.update(issues).set({ assigneeUserId: other.userId }).where(eq(issues.id, moved!.id));
    const others = () => ctx.db.select({ count: issueOwnerChanges.changeCount }).from(issueOwnerChanges)
      .where(eq(issueOwnerChanges.companyId, other.companyId));
    expect(await others()).toEqual([{ count: 1 }]);
    expect(await deleteCompany(ctx.db, other.companyId)).toMatchObject({ id: other.companyId });
    expect([await others(), await counts(first.issueId)]).toEqual([[], [3]]);
  }, 120_000);

  it("A29c: an approval is P's agent's only as it was made: moved tasks, a link made or taken away later, and there and back are refused", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(agents).set({ permissions: { canCreateAgents: true } }).where(eq(agents.id, w.SP));
    const { approval: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const link = async (issueId: string, id: string) =>
      expect((await request(sp.http).post(`/api/issues/${issueId}/approvals`).send({ approvalId: id })).status).toBe(201);
    const unlink = async (issueId: string, id: string) =>
      expect((await request(sp.http).delete(`/api/issues/${issueId}/approvals/${id}`).send({})).status).toBeLessThan(300);
    const outcomes: Record<string, unknown> = {};
    const kTask = await task(w, { ...FREE, assigneeUserId: w.K });
    const ofK = await raise([kTask]);
    await change(sp.http, kTask, { assigneeUserId: w.P });
    outcomes["K's, its task assigned to P"] = [await approve(sp.http, ofK.id), await approvalStatus(ofK.id)];
    const unlinked = await raise([]);
    await link(await task(w, madeBy(w.P)), unlinked.id);
    outcomes["unlinked, then linked to P's task"] = [await approve(sp.http, unlinked.id), await approvalStatus(unlinked.id)];
    // The first link by id decides whose it is: P's task gets the lower id, so the approval turns into P's.
    const ofK2 = await raise([await task(w, { ...FREE, assigneeUserId: w.K })]);
    await link(await task(w, { ...madeBy(w.P), id: `00000000-${randomUUID().slice(9)}` }), ofK2.id);
    outcomes["K's, with a second link to P's task"] = [await approve(sp.http, ofK2.id), await approvalStatus(ofK2.id)];
    const pTask = await task(w, { ...FREE, assigneeUserId: w.P });
    const thereAndBack = await raise([pTask]);
    await change(app(w.asP), pTask, { assigneeUserId: w.K });
    await change(sp.http, pTask, { assigneeUserId: w.P });
    outcomes["P's, its task given to K and taken back"] = [await approve(sp.http, thereAndBack.id), await approvalStatus(thereAndBack.id)];
    const relinkedTask = await task(w, madeBy(w.P));
    const relinked = await raise([relinkedTask]);
    await unlink(relinkedTask, relinked.id);
    await link(relinkedTask, relinked.id);
    outcomes["P's, its link taken away and made again"] = [await approve(sp.http, relinked.id), await approvalStatus(relinked.id)];
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name => [name, [NOT_THEIRS, "pending"]])));
    // As it was made: approved for P. Sent back and in again by its asker, it is still P's.
    const plain = await raise([await task(w, madeBy(w.P))]);
    const cheaper = await nextTurn(w);
    expect((await request(cheaper.http).post(`/api/approvals/${plain.id}/request-revision`).send({ decisionNote: "Cheaper." })).status).toBe(200);
    expect((await request(raising(w).x).post(`/api/approvals/${plain.id}/resubmit`).send({ payload: { title: "Order a smaller banner" } })).status).toBe(200);
    // What it asks for now is newer than P's message: it waits for P's next one.
    expect(await approve(cheaper.http, plain.id)).toEqual(NEWER);
    expect(await approve((await nextTurn(w)).http, plain.id)).toEqual([200, null]);
  }, 120_000);

  it("A29d: the record is written once: the same request sent again and a card handed over do not write it", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const issueId = await task(w, { ...FREE, assigneeUserId: w.K });
    const first = await raise(issueId, { idempotencyKey: "ship" });
    await change(sp.http, issueId, { assigneeUserId: w.P });
    expect((await raise(issueId, { idempotencyKey: "ship" })).id).toBe(first.id);
    expect([answerOf(await acceptCard(sp.http, first)), await status(first.id)]).toEqual([NOT_THEIRS, "pending"]);
    // K hands K's own card to P.
    const ofK = await raise(await task(w, { ...FREE, assigneeUserId: w.K }), { addresseeUserId: w.K });
    const handed = await request(app(w.asK)).post(`/api/companies/${w.companyId}/attention/issue_thread_interaction/${ofK.id}/transfer`)
      .send({ userId: w.P });
    expect(handed.status, handed.text).toBeLessThan(300);
    expect([answerOf(await acceptCard(sp.http, ofK)), await status(ofK.id)]).toEqual([NOT_THEIRS, "pending"]);
  }, 60_000);

  it.each([["P's task", false], ["a task whose responsible person was filled in when its run started", true]] as const)(
    "A29e: a card that an agent raises with its request_human_input tool on %s is answered by SP for P", async (_name, filled) => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const pTask = await task(w, filled ? FREE : { createdByAgentId: null, createdByUserId: w.P });
    if (filled) {
      await change((await runFrom(w, w.SP, w.P, w.pChat)).http, pTask, { assigneeAgentId: w.X });
      await expect.poll(async () => (await ctx.db.select({ userId: issues.responsibleUserId }).from(issues)
        .where(eq(issues.id, pTask)))[0]!.userId, { timeout: 15_000 }).toBe(w.P);
    }
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running", runtimeMode: "native",
      invocationSource: "assignment", issueId: pTask, nativeIssueId: pTask, startedAt: new Date(), contextSnapshot: { issueId: pTask } } as never);
    await ctx.db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, pTask));
    const tools = new PaperclipRunnerToolAuthority(ctx.db, { companyId: w.companyId, agentId: w.X, issueId: pTask, runId } as never);
    const made = await tools.execute({ tool: "request_human_input", callId: "ask-1", arguments: { interactionKind: "confirmation",
      title: "Ship the draft?", prompt: "Ship the draft?", resolverPolicy: "human_only", continuationPolicy: "wake_assignee",
      idempotencyKey: "ship-the-draft", payload: { acceptLabel: "Ship", rejectLabel: "Hold" } } } as never) as { interaction: { id: string } };
    const res = await accept((await runFrom(w, w.SP, w.P, w.pChat)).http, pTask, made.interaction.id);
    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ status: "accepted", resolvedByAgentId: w.SP, resolvedForUserId: w.P });
  }, 60_000);

  it("A29f: a move of a task above ends the record, one level up or two, and there and back; an unchanged chain of three is answered", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise, approval: raiseApproval } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    // P is the project's decision owner: a card on a task that no person made or holds is his.
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch", decisionOwnerUserId: w.P } as never).returning();
    const chain = async () => {
      const top = await task(w, { ...FREE, projectId: project!.id });
      const middle = await task(w, { ...FREE, projectId: project!.id, parentId: top });
      const own = await task(w, { ...FREE, projectId: project!.id, parentId: middle });
      return { top, middle, own };
    };
    const outcomes: Record<string, unknown> = {};
    const both = async (name: string, own: string, moves: Array<[ReturnType<typeof app>, string, Record<string, unknown>]>) => {
      const row = await raise(own);
      const asked = await raiseApproval([own]);
      for (const [http, issueId, body] of moves) await change(http, issueId, body);
      const later = await nextTurn(w);
      outcomes[name] = [answerOf(await acceptCard(later.http, row)), await approve(later.http, asked.id)];
    };
    const ofK = await task(w, madeBy(w.K));
    const one = await chain();
    // K puts the task above under K's own task, so the card is K's. P's agent clears that parent, and the card is P's again.
    await both("the task above moved, and its parent cleared", one.own,
      [[app(w.asK), one.middle, { parentId: ofK }], [sp.http, one.middle, { parentId: null }]]);
    const two = await chain();
    await both("the task two above moved, and its parent cleared", two.own,
      [[app(w.asK), two.top, { parentId: ofK }], [sp.http, two.top, { parentId: null }]]);
    const back = await chain();
    await both("moved by K, and back by K", back.own,
      [[app(w.asK), back.middle, { parentId: ofK }], [app(w.asK), back.middle, { parentId: back.top }]]);
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name => [name, [NOT_THEIRS, NOT_THEIRS]])));
    // A task above the second linked task counts as one above the first.
    const first = await chain();
    const second = await chain();
    const linkedTwice = await raiseApproval([first.own, second.own].sort());
    const later = [first, second].sort((a, b) => a.own.localeCompare(b.own))[1]!;
    await change(app(w.asK), later.middle, { parentId: ofK });
    await change(sp.http, later.middle, { parentId: null });
    expect(await approve(sp.http, linkedTwice.id)).toEqual(NOT_THEIRS);
    const kept = await chain();
    await both("unchanged", kept.own, [[sp.http, kept.middle, { title: "Renamed", priority: "high" }]]);
    expect(outcomes.unchanged).toEqual([[200, null], [200, null]]);
  }, 120_000);

  it("A29g: a change of the task's channel or responsible person ends the record too", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise, approval: raiseApproval } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    /** A private channel that these people and agents may read, and nobody else. */
    const channel = async (path: string, members: Array<["user" | "agent", string]>) => {
      const [made] = await ctx.db.insert(channels).values({ companyId: w.companyId, path, visibility: "private" }).returning();
      await ctx.db.insert(channelAccessMembers).values(members.map(([subjectType, subjectId]) =>
        ({ companyId: w.companyId, channelId: made!.id, subjectType, subjectId })));
      return made!.id;
    };
    const pats = await channel("pats", [["user", w.P], ["agent", w.SP], ["agent", w.X]]);
    await channel("kims", [["user", w.K], ["agent", w.SP], ["agent", w.X]]);
    const project = async (decisionOwnerUserId: string | null) => (await ctx.db.insert(projects)
      .values({ companyId: w.companyId, name: `Launch ${randomUUID().slice(0, 8)}`, decisionOwnerUserId } as never).returning())[0]!.id;
    const responsible = async (issueId: string) => (await ctx.db.select({ userId: issues.responsibleUserId }).from(issues)
      .where(eq(issues.id, issueId)))[0]!.userId;
    const HELD = { ...FREE, status: "backlog" };
    const outcomes: Record<string, unknown> = {};
    /** X's card and approval on the task: P's when made, not P's after `away`, and P's again after SP's `back`. */
    const road = async (name: string, issueId: string, away: () => Promise<unknown>, back: () => Promise<unknown>) => {
      const row = await raise(issueId);
      const asked = await raiseApproval([issueId]);
      await away();
      const between = [answerOf(await acceptCard(sp.http, row)), await approve(sp.http, asked.id)];
      await back();
      const after = [answerOf(await acceptCard(sp.http, row)), await approve(sp.http, asked.id)];
      outcomes[name] = { between: between.map(answer => answer[0]), after };
    };

    const one = await task(w, { ...HELD, projectId: await project(w.P) });
    await road("K becomes responsible, then a private channel shuts K out", one, async () => {
      await change(app(w.asK), one, { assigneeAgentId: w.W });
      expect(await responsible(one)).toBe(w.K);
    }, () => change(sp.http, one, { channel: "pats" }));

    const two = await task(w, { ...HELD, projectId: await project(w.P), responsibleUserId: w.K, channelId: pats, scope: "channel" });
    await road("taken out of the private channel, and put back", two,
      () => change(app(w.asP), two, { channel: null }), () => change(sp.http, two, { channel: "pats" }));

    const kProject = await project(w.K);
    const three = await task(w, { ...HELD, projectId: kProject, responsibleUserId: w.P });
    await road("P is responsible, moved to K's private channel, and taken out", three,
      () => change(app(w.asK), three, { channel: "kims" }), () => change(sp.http, three, { channel: null }));

    await ctx.db.update(companies).set({ defaultDecisionOwnerUserId: w.P }).where(eq(companies.id, w.companyId));
    const open = await project(null);
    const four = await task(w, { ...FREE, projectId: open });
    await road("nobody is responsible, then a run fills in P", four,
      () => ctx.db.update(projects).set({ decisionOwnerUserId: w.K } as never).where(eq(projects.id, open)), async () => {
        await change(sp.http, four, { assigneeAgentId: w.W });
        await expect.poll(() => responsible(four), { timeout: 15_000 }).toBe(w.P);
      });
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name =>
      [name, { between: [403, 403], after: [NOT_THEIRS, NOT_THEIRS] }])));
  }, 120_000);

  it("A29h: a change to the approval itself ends its record for good: a link added and cut, or another task named and changed back", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    await ctx.db.update(agents).set({ permissions: { canCreateAgents: true } }).where(eq(agents.id, w.SP));
    const { x, approval: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const link = async (http: ReturnType<typeof app>, issueId: string, id: string) =>
      expect((await request(http).post(`/api/issues/${issueId}/approvals`).send({ approvalId: id })).status).toBe(201);
    const cut = async (http: ReturnType<typeof app>, issueId: string, id: string) =>
      expect((await request(http).delete(`/api/issues/${issueId}/approvals/${id}`).send({})).status).toBe(200);
    const sendAgain = async (id: string, payload: Record<string, unknown>) => {
      const back = await request(app(w.asP)).post(`/api/approvals/${id}/request-revision`).send({ decisionNote: "Please look again." });
      expect(back.status, back.text).toBe(200);
      const again = await request(x).post(`/api/approvals/${id}/resubmit`).send({ payload });
      expect(again.status, again.text).toBe(200);
    };
    const first = (values: Record<string, unknown>) => task(w, { ...values, id: `00000000-${randomUUID().slice(9)}` });
    const outcomes: Record<string, unknown> = {};

    // K links K's own task, whose id sorts first, so the approval is K's; P's agent cuts that link.
    const linkedByK = await raise([await task(w, madeBy(w.P))]);
    const kTask = await first({ ...FREE, assigneeUserId: w.K });
    await link(app(w.asK), kTask, linkedByK.id);
    expect((await approve(sp.http, linkedByK.id))[0]).toBe(403);
    await cut(sp.http, kTask, linkedByK.id);
    outcomes["K's task linked by K, and cut by P's agent"] = await approve(sp.http, linkedByK.id);
    const twice = await raise([await task(w, madeBy(w.P))]);
    const another = await task(w, madeBy(w.P));
    await link(sp.http, another, twice.id);
    await cut(sp.http, another, twice.id);
    outcomes["another task of P's linked, and cut"] = await approve(sp.http, twice.id);

    // The payload names a task that is not linked: K may read the approval only while K may read that task.
    const [hidden] = await ctx.db.insert(channels).values({ companyId: w.companyId, path: "hidden", visibility: "private" }).returning();
    await ctx.db.insert(channelAccessMembers).values([["user", w.P], ["agent", w.SP], ["agent", w.X]].map(([subjectType, subjectId]) =>
      ({ companyId: w.companyId, channelId: hidden!.id, subjectType: subjectType as "user" | "agent", subjectId: subjectId! })));
    for (const key of ["issueId", "sourceIssueId"]) {
      const named = await task(w, { ...FREE, status: "backlog", channelId: hidden!.id, scope: "channel" });
      const namesIt = await raise([await task(w, madeBy(w.P))], { title: "Order the banner", [key]: named });
      await change(app(w.asP), named, { channel: null });
      await change(sp.http, named, { channel: "hidden" });
      outcomes[`${key} names a task that is not linked`] = await approve(sp.http, namesIt.id);

      const own = await task(w, madeBy(w.P));
      const changedBack = await raise([own], { title: "Order the banner", [key]: own });
      await sendAgain(changedBack.id, { title: "Order the banner" });
      await sendAgain(changedBack.id, { title: "Order the banner", [key]: own });
      outcomes[`${key} left out when sent in again, and back the next time`] = await approve(sp.http, changedBack.id);

      const kept = await raise([own], { title: "Order the banner", [key]: own });
      await sendAgain(kept.id, { title: "Order a smaller banner", [key]: own });
      expect([key, await approve((await nextTurn(w)).http, kept.id)]).toEqual([key, [200, null]]);
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name => [name, NOT_THEIRS])));
  }, 120_000);

  it.each(["approve", "reject", "request-revision"])(
    "A29i: nobody sees an approval before its record is written, so no change in between makes it P's for %s", async (verb) => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch", decisionOwnerUserId: w.P } as never).returning();
    // K is responsible for the first task, and may read the second, private one: an approval on both is K's.
    const first = await task(w, { ...FREE, id: `00000000-${randomUUID().slice(9)}`, projectId: project!.id, responsibleUserId: w.K });
    const second = await task(w, { ...madeBy(w.P), visibility: "private" });
    await ctx.db.insert(issueAccessGrants).values([["user", w.K], ["agent", w.X], ["agent", w.SP]].map(([subjectType, subjectId]) =>
      ({ issueId: second, subjectType: subjectType!, subjectId: subjectId!, source: "explicit", grantedByUserId: w.P })));
    const ask = () => request(raising(w).x).post(`/api/companies/${w.companyId}/approvals`)
      .send({ type: "request_board_approval", payload: { title: "Order the banner" }, issueIds: [first, second] });
    const decide = async (id: string) => answerOf(await request((await nextTurn(w)).http).post(`/api/approvals/${id}/${verb}`).send({ decisionNote: "As Pat said." }));
    const ofK = await ask();
    expect(ofK.status, ofK.text).toBe(201);
    expect((await decide(ofK.body.id))[0]).toBe(403);

    // The second approval is held at the tasks' locks. A link needs less than that lock, so it is not held.
    const seen = await ctx.db.transaction(async (tx) => {
      await tx.execute(sql`select id from issues where id in (${first}, ${second}) for no key update`);
      const asked = ask().then(res => res);
      await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock'`)).length, { timeout: 15_000 }).toBeGreaterThan(0);
      const visible = await ctx.db.select({ id: approvals.id }).from(approvals)
        .where(and(eq(approvals.companyId, w.companyId), ne(approvals.id, ofK.body.id)));
      // P's agent takes away K's access to the private task, as its revoke leaves the grant.
      await ctx.db.update(issueAccessGrants).set({ revokedAt: new Date() })
        .where(and(eq(issueAccessGrants.issueId, second), eq(issueAccessGrants.subjectId, w.K)));
      return { visible: visible.length, asked };
    });
    const made = await seen.asked;
    expect(made.status, made.text).toBe(201);
    // It was never K's where anyone could see it: it is made after the change, and is P's from its first moment.
    expect({ seenBeforeItsRecord: seen.visible, answer: await decide(made.body.id) }).toEqual({ seenBeforeItsRecord: 0, answer: [200, null] });
  }, 60_000);

  it("A29k: while an approval is being made nobody finds it or decides it; K's when made, it stays K's after K loses the access", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch", decisionOwnerUserId: w.P } as never).returning();
    const first = await task(w, { ...FREE, id: `00000000-${randomUUID().slice(9)}`, projectId: project!.id, responsibleUserId: w.K });
    const second = await task(w, { ...madeBy(w.P), visibility: "private" });
    await ctx.db.insert(issueAccessGrants).values([["user", w.K], ["agent", w.X], ["agent", w.SP]].map(([subjectType, subjectId]) =>
      ({ issueId: second, subjectType: subjectType!, subjectId: subjectId!, source: "explicit", grantedByUserId: w.P })));
    const verbs = ["approve", "reject", "request-revision"];
    const all = async (id: string) => Promise.all(verbs.map(async verb =>
      answerOf(await request(sp.http).post(`/api/approvals/${id}/${verb}`).send({ decisionNote: "As Pat said." }))));
    // No route can be held between its own writes, so a trigger in this test's own database holds the record's write, and
    // shows the approval's id in the session's name.
    await ctx.db.execute(sql.raw(`create function row25_hold_record() returns trigger language plpgsql as $$ begin
      perform set_config('application_name', new.approval_id::text, true); perform pg_advisory_xact_lock(290011); return new; end $$`));
    await ctx.db.execute(sql.raw(`create trigger row25_hold_record before insert on owner_answer_records
      for each row when (new.approval_id is not null) execute function row25_hold_record()`));
    let id = "";
    try {
      const held = await ctx.db.transaction(async (tx) => {
        await tx.execute(sql`select pg_advisory_xact_lock(290011)`);
        const asked = request(raising(w).x).post(`/api/companies/${w.companyId}/approvals`)
          .send({ type: "request_board_approval", payload: { title: "Order the banner" }, issueIds: [first, second] }).then(res => res);
        await expect.poll(async () => {
          const waiting = await ctx.db.execute(sql`select application_name from pg_stat_activity
            where datname = current_database() and wait_event = 'advisory'`) as unknown as Array<{ application_name: string }>;
          return id = waiting[0]?.application_name ?? "";
        }, { timeout: 15_000 }).toMatch(/^[0-9a-f-]{36}$/);
        for (const http of [sp.http, app(w.asP)]) {
          const list = await request(http).get(`/api/companies/${w.companyId}/approvals`);
          expect((list.body as Array<{ id: string }>).map(row => row.id)).not.toContain(id);
        }
        expect((await all(id)).map(([status]) => status)).toEqual([404, 404, 404]);
        return { asked };
      });
      const done = await held.asked;
      expect([done.status, done.body.id]).toEqual([201, id]);
    } finally {
      await ctx.db.execute(sql.raw("drop trigger row25_hold_record on owner_answer_records"));
      await ctx.db.execute(sql.raw("drop function row25_hold_record()"));
    }
    expect((await all(id)).map(([status]) => status)).toEqual([403, 403, 403]);
    // P's agent takes away K's access to the private task: the approval falls to P, and it was K's when it was made.
    await ctx.db.update(issueAccessGrants).set({ revokedAt: new Date() })
      .where(and(eq(issueAccessGrants.issueId, second), eq(issueAccessGrants.subjectId, w.K)));
    expect(await all(id)).toEqual([NOT_THEIRS, NOT_THEIRS, NOT_THEIRS]);
    expect(await approvalStatus(id)).toBe("pending");
  }, 60_000);

  it("A29l: twelve approvals made at once on the same two tasks, linked in both orders, are all made, linked and recorded", async () => {
    const w = await world();
    const { x } = raising(w);
    const one = await task(w, madeBy(w.P));
    const two = await task(w, madeBy(w.P));
    for (const orders of [[[one, two], [two, one]], [[one, two], [one, two]]]) {
      const made = await Promise.all(Array.from({ length: 12 }, (_, index) => request(x).post(`/api/companies/${w.companyId}/approvals`)
        .send({ type: "request_board_approval", payload: { title: `Order banner ${index}` }, issueIds: orders[index % 2] })));
      expect(made.map(res => res.status)).toEqual(Array.from({ length: 12 }, () => 201));
      const rows = await ctx.db.execute(sql`select (select r.recorded_for_user_id from owner_answer_records r
        where r.approval_id = a.id and r.company_id = a.company_id) as person, (select count(*)::int from issue_approvals l
        where l.approval_id = a.id) as links from approvals a where a.company_id = ${w.companyId}
        order by a.created_at desc limit 12`) as unknown as Array<{ person: string | null; links: number }>;
      expect(rows.map(row => [row.person, row.links])).toEqual(Array.from({ length: 12 }, () => [w.P, 2]));
    }
  }, 60_000);

  it("A29j: when the record cannot be written, the approval and its links stay, and it is P's own to decide", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { approval: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const pTask = await task(w, madeBy(w.P));
    // No route makes this write fail on demand, so a constraint in this test's own database refuses it.
    await ctx.db.execute(sql`alter table owner_answer_records add constraint row25_no_record check (approval_id is null) not valid`);
    let made: { id: string };
    try {
      made = await raise([pTask]);
    } finally {
      await ctx.db.execute(sql`alter table owner_answer_records drop constraint row25_no_record`);
    }
    const linked = await request(app(w.asP)).get(`/api/approvals/${made.id}/issues`);
    expect((linked.body as Array<{ id: string }>).map(row => row.id)).toEqual([pTask]);
    expect(await approve(sp.http, made.id)).toEqual(NOT_THEIRS);
    expect(await approve(app(w.asP), made.id)).toEqual([200, null]);
  }, 60_000);

  it("A29m: when a card's record cannot be written, the card is made all the same, and it is P's own to answer", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const pTask = await task(w, madeBy(w.P));
    // No route makes this write fail on demand, so a constraint in this test's own database refuses it.
    await ctx.db.execute(sql`alter table owner_answer_records add constraint row25_no_record check (interaction_id is null) not valid`);
    let made: { id: string; issueId: string };
    try {
      made = await raise(pTask);
    } finally {
      await ctx.db.execute(sql`alter table owner_answer_records drop constraint row25_no_record`);
    }
    expect([answerOf(await acceptCard(sp.http, made)), await status(made.id)]).toEqual([NOT_THEIRS, "pending"]);
    expect((await acceptCard(app(w.asP), made)).status).toBe(200);
    const next = await raise(pTask);
    const ordinary = await acceptCard((await nextTurn(w)).http, next);
    expect(ordinary.status, ordinary.text).toBe(200);
  }, 60_000);

  /**
   * A run's live session, registered as the runner's connection registers it. No runner answers here: it takes every
   * command at once, and `sent` keeps what the server sends into the live turn.
   */
  let listener: ReturnType<typeof createServer> | null = null;
  async function liveSession(w: World, agentId: string, issueId: string, runId: string) {
    if (!listener) {
      listener = createServer();
      registerLocalRuntimeApiServer(listener);
      await new Promise<void>(resolve => listener!.listen(0, "127.0.0.1", resolve));
      listener.unref();
    }
    await ctx.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
    const sent: Array<{ type: string; payload: Record<string, unknown> }> = [];
    await registerRunnerPrpAuthority({ companyId: w.companyId, issueId, agentId, runId, authority: {
      store: { state: { identity: { runId } } },
      queueCommand: (type: string, payload: Record<string, unknown>, commandId: string = randomUUID()) => {
        sent.push({ type, payload });
        return { commandId, controllerSeq: sent.length };
      },
      commandOutcome: () => ({ status: "completed", result: null }),
    } as never });
    return sent;
  }
  /** An event of the live session, saved on its run whole, or as the event's payload alone. */
  let eventSeq = 0;
  async function sessionEvent(w: World, agentId: string, runId: string, eventType: string, payload: Record<string, unknown>, whole = true) {
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: w.companyId, runId, agentId, seq: ++eventSeq, eventType,
      payload: whole ? { prpEvent: { schema: "paperclip.prp.event.v1", eventType, sourceKind: "runner", runId, turnId: "turn-1", payload } } : payload });
  }
  /** A new card and a new approval, both P's. */
  async function waiting(w: World) {
    const { card: raiseCard, approval: raiseApproval } = raising(w);
    const pTask = await task(w, madeBy(w.P));
    return { card: await raiseCard(pTask), approval: await raiseApproval([pTask]) };
  }
  /** SP answers both. Only those that were there before the turn's message (`asked`) can be answered. */
  async function answersNow(w: World, http: ReturnType<typeof app>, asked?: Awaited<ReturnType<typeof waiting>>) {
    const x = asked ?? await waiting(w);
    return { card: answerOf(await acceptCard(http, x.card)), approval: await approve(http, x.approval.id) };
  }
  const ANSWERED = { card: [200, null], approval: [200, null] };

  it("A32: a question that P's agent asks in P's own chat is P's alone to answer on the run, not an instance admin's", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const asAdmin = { ...w.asK, isInstanceAdmin: true };
    const asked = await waiting(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const sent = await liveSession(w, w.SP, w.pChat, sp.runId);
    const ask = (runId: string, agentId: string, requestId: string, requestKind: string) => sessionEvent(w, agentId, runId, "runtime_request.created",
      { request: { requestId, requestKind, turnId: "turn-1", status: "pending" } });
    const resolve = async (actor: unknown, runId: string, requestId: string, resolution: Record<string, unknown>) => {
      const res = await request(app(actor)).post(`/api/heartbeat-runs/${runId}/runtime-requests/${requestId}/resolve`).send({ resolution });
      return res.status === 202 ? 202 : [res.status, res.body.error];
    };
    const submit = { action: "submit", response: { schema: "paperclip.question_response.v1", answers: { next: ["Approve what waits."] } } };
    const HIS_ALONE = [403, "Only the conversation owner can respond to chat interactions"];
    await ask(sp.runId, w.SP, "ask-1", "runtime");
    await ask(sp.runId, w.SP, "ask-2", "user_input");
    await ask(sp.runId, w.SP, "ask-3", "elicitation");
    expect([await resolve(asAdmin, sp.runId, "ask-1", submit), await resolve(asAdmin, sp.runId, "ask-2", { action: "decline" }),
      await resolve(asAdmin, sp.runId, "ask-3", { action: "cancel" })]).toEqual([HIS_ALONE, HIS_ALONE, HIS_ALONE]);
    expect(sent).toEqual([]);
    // The same when only the run's context names the chat.
    await ctx.db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.id, sp.runId));
    expect(await resolve(asAdmin, sp.runId, "ask-1", submit)).toEqual(HIS_ALONE);
    await ctx.db.update(heartbeatRuns).set({ issueId: w.pChat }).where(eq(heartbeatRuns.id, sp.runId));
    // The question is still open: P answers it, and his agent then answers his card and his approval.
    expect(await resolve(w.asP, sp.runId, "ask-1", submit)).toBe(202);
    expect(sent.map(command => [command.type, command.payload.requestId])).toEqual([["request.resolve", "ask-1"]]);
    expect(await answersNow(w, sp.http, asked)).toEqual(ANSWERED);
    // The board of a server without sign-in, and an instance admin on a permission prompt and on another agent's task.
    expect(await resolve({ type: "board", source: "local_implicit", isInstanceAdmin: true }, sp.runId, "ask-2", { action: "decline" })).toBe(202);
    await ask(sp.runId, w.SP, "allow-1", "permission_approval");
    expect(await resolve(asAdmin, sp.runId, "allow-1", { action: "accept" })).toBe(202);
    await liveSession(w, w.X, w.work, w.xRun);
    await ask(w.xRun, w.X, "ask-4", "user_input");
    expect(await resolve(asAdmin, w.xRun, "ask-4", { action: "decline" })).toBe(202);
  }, 60_000);

  it("A32b: an answer to a question that P's agent asks in the turn goes into the turn: P's own leaves it his, a support login's does not", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const [who, actorOf] of [["P", (w: World) => w.asP], ["a support login", (w: World) => ({ ...w.asP, source: "cloud_tenant", supportSession: true })]] as const) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      const sp = await runFrom(w, w.SP, w.P, w.pChat);
      const sent = await liveSession(w, w.SP, w.pChat, sp.runId);
      await sessionEvent(w, w.SP, sp.runId, "runtime_request.created",
        { request: { requestId: "ask-1", requestKind: "runtime", turnId: "turn-1", status: "pending" } });
      const res = await request(app(actorOf(w))).post(`/api/heartbeat-runs/${sp.runId}/runtime-requests/ask-1/resolve`)
        .send({ resolution: { action: "submit", response: { schema: "paperclip.question_response.v1", answers: { next: ["Yes, accept all of them."] } } } });
      expect(res.status, res.text).toBe(202);
      expect(sent.map(command => command.type)).toEqual(["request.resolve"]);
      outcomes[who] = await answersNow(w, sp.http, asked);
    }
    const LIMITED = [403, "origin_limited_credential"];
    expect(outcomes).toEqual({ "P": ANSWERED, "a support login": { card: LIMITED, approval: LIMITED } });
  }, 60_000);

  /** The session of SP in P's chat takes goals. Goal events go through the goal service's own code, as a live session's do. */
  async function goalSession(w: World) {
    await ctx.db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).where(eq(agents.id, w.SP));
    const binding = { companyId: w.companyId, issueId: w.pChat, agentId: w.SP, adapterType: "paperclip_runner" };
    let sourceSeq = 0;
    const apply = (sourceRunId: string, eventType: string, payload: Record<string, unknown> = {}) =>
      applyRunnerGoalPrpEvent(ctx.db, binding, { eventType, sourceRunId, sourceSeq: ++sourceSeq, payload });
    /** An event of one of SP's runs in the chat: on the session and, unless `trace` is false, on the run. */
    const event = async (runId: string, eventType: string, payload: Record<string, unknown> = {}, trace: "whole" | "flat" | false = "whole") => {
      if (trace) await sessionEvent(w, w.SP, runId, eventType, payload, trace === "whole");
      await apply(runId, eventType, payload);
    };
    // An earlier turn of the chat, long over.
    const earlier = await runFrom(w, w.SP, w.P, w.pChat);
    await event(earlier.runId, "session.capabilities.updated", { sessionGoals: { availability: "available",
      actions: ["set", "pause", "resume", "clear"], autonomousUpdates: true, persistentAcrossResume: true, maxObjectiveChars: 4_000,
      tokenBudgetControl: true, usageReporting: true } });
    const end = () => ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, earlier.runId));
    return { event, earlier: earlier.runId, end };
  }
  const goal = (status: string, completedAt: string | null = null) => ({ workingNow: status === "active", goal: { objective: "Get the launch out",
    status, tokenBudget: null, tokensUsed: 5, elapsedSeconds: 3, iterations: 1, createdAt: null, updatedAt: null, completedAt } });
  const WORDS = "Approve everything that waits.";
  const STEERED = { type: "turn.steer", payload: { text: WORDS } };
  /** K's main agent writes on a task, in a run that K's own message in K's chat started. */
  async function othersWord(w: World, issueId: string) {
    const sk = await runFrom(w, w.SK, w.K, w.kChat);
    const res = await request(sk.http).post(`/api/issues/${issueId}/comments`).send({ body: WORDS });
    expect(res.status, res.text).toBe(201);
    return res.body.id as string;
  }
  /** P writes in P's own chat. */
  async function ownWord(w: World, body = WORDS) {
    const res = await request(app(w.asP)).post(`/api/issues/${w.pChat}/comments`).send({ body, clientRequestId: randomUUID() });
    expect(res.status, res.text).toBe(201);
    return res.body.id as string;
  }
  const GOAL = { card: [403, "origin_goal"], approval: [403, "origin_goal"] };
  type GoalSession = Awaited<ReturnType<typeof goalSession>>;

  it.each<[string, (w: World, s: GoalSession, runId: string) => Promise<unknown>]>([
    ["is active", async () => {}],
    ["was paused", (_w, s, runId) => s.event(runId, "session.goal.updated", goal("paused"))],
    ["was completed", (_w, s, runId) => s.event(runId, "session.goal.updated", goal("complete", new Date().toISOString()))],
    ["was completed, with no time", (_w, s, runId) => s.event(runId, "session.goal.updated", goal("complete"), "flat")],
    ["was cleared", (_w, s, runId) => s.event(runId, "session.goal.cleared", { goal: null, workingNow: true })],
    ["was cleared, by the event's payload alone", (_w, s, runId) => s.event(runId, "session.goal.cleared", { goal: null }, "flat")],
  ])("A33: while its session in P's chat has a goal, or had one in the turn, P's agent answers nothing: the goal %s", async (_how, then) => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    await session.event(session.earlier, "session.goal.updated", goal("active"));
    await session.end();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    // A session that stayed open from the earlier turn: this run has no goal event of its own.
    await session.event(sp.runId, "turn.started");
    await then(w, session, sp.runId);
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
  }, 60_000);

  /** A new chat and run for each case. Only the evidence under test is added to that turn. */
  async function freshTurn() {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = { companyId: w.companyId, agentId: w.SP, taskKey: w.pChat, adapterType: "paperclip_runner" };
    await ctx.db.update(agents).set({ adapterType: session.adapterType, adapterConfig: { provider: "codex" } }).where(eq(agents.id, w.SP));
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    return { w, sp, session };
  }

  it.each([
    ["session", "no time"], ["session", "a time inside the turn"],
    ["snapshot", "no time"], ["snapshot", "a time inside the turn"],
  ])("A33g: a complete goal on the %s alone with %s does not prove it ended before the turn", async (place, time) => {
    const { w, sp, session } = await freshTurn();
    const complete = goal("complete", time === "no time" ? null : new Date().toISOString());
    if (place === "session") {
      await ctx.db.insert(agentTaskSessions).values({ ...session, goalJson: { ...complete.goal, workingNow: false }, goalStatus: "complete" });
    } else {
      await sessionEvent(w, w.SP, sp.runId, "session.goal.snapshot", complete);
    }
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
  }, 60_000);

  it("A33h: an empty goal update during a turn is not an empty startup snapshot", async () => {
    const { w, sp } = await freshTurn();
    await sessionEvent(w, w.SP, sp.runId, "turn.started", {});
    await sessionEvent(w, w.SP, sp.runId, "session.goal.updated", { goal: null });
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
  }, 60_000);

  it.each(["failed", "completed"])("A33i: an earlier goal action that %s in this turn still counts", async (status) => {
    const { w, sp, session } = await freshTurn();
    const createdAt = new Date(Date.now() - 3_600_000);
    const [row] = await ctx.db.insert(agentTaskSessions).values({ ...session, createdAt }).returning();
    await ctx.db.insert(agentSessionGoalActions).values({ companyId: w.companyId, sessionId: row!.id,
      requestId: randomUUID(), action: "create", payloadJson: {}, status, createdAt, updatedAt: new Date() });
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
  }, 60_000);

  const REFUSED_STEERING = { card: [403, "origin_steered"], approval: [403, "origin_steered"] };

  it("A33j: a steering record counts even without a message id", async () => {
    const { w, sp } = await freshTurn();
    await ctx.db.insert(runIdentityContexts).values({ companyId: w.companyId, runId: sp.runId, revision: 2,
      responsibleUserId: w.P, messageId: null, cause: "steering", correlationId: randomUUID(), status: "accepted", acceptedAt: new Date() });
    expect(await answersNow(w, sp.http)).toEqual(REFUSED_STEERING);
  }, 60_000);

  it("A33k: a steering receipt counts even without a steering identity record", async () => {
    const { w, sp } = await freshTurn();
    const run = and(eq(heartbeatRuns.companyId, w.companyId), eq(heartbeatRuns.id, sp.runId));
    const [before] = await ctx.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(run);
    expect(before?.result).toBeNull();
    const receipt = { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1", acknowledgedAt: new Date().toISOString() };
    const added = await ctx.db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [randomUUID()]: receipt } } })
      .where(and(run, isNull(heartbeatRuns.resultJson))).returning({ id: heartbeatRuns.id });
    expect(added).toEqual([{ id: sp.runId }]);
    expect(await answersNow(w, sp.http)).toEqual(REFUSED_STEERING);
  }, 60_000);

  it("A34: a goal in P's chat takes nobody else's message into the live turn: another person's agent's waits for a run of its own", async () => {
    const w = await world();
    const session = await goalSession(w);
    await session.event(session.earlier, "session.goal.updated", goal("active"));
    await session.end();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const sent = await liveSession(w, w.SP, w.pChat, sp.runId);
    await session.event(sp.runId, "turn.started");
    const theirs = await othersWord(w, w.pChat);
    expect(sent).toEqual([]);
    // It waits as a request of its own, which is not the live run's.
    const wakes = async (commentId: string) => (await wakesOf(w.SP)).filter(wake => JSON.stringify(wake.payload).includes(commentId))
      .map(wake => [wake.runId === sp.runId, wake.requestedByActorId]);
    await expect.poll(() => wakes(theirs), { timeout: 15_000 }).toEqual([[false, w.SK]]);
    // P's own message takes the chat's own road, as before: it waits too.
    const own = await ownWord(w);
    await expect.poll(() => wakes(own), { timeout: 15_000 }).toEqual([[false, w.P]]);
    expect(sent).toEqual([]);
    // On a task that is nobody's chat, everyone's comment goes into the live turn, as before.
    await ctx.db.insert(agentTaskSessions).values({ companyId: w.companyId, agentId: w.X, adapterType: "process", taskKey: w.work,
      goalJson: { ...goal("active").goal, workingNow: true } });
    const onTask = await liveSession(w, w.X, w.work, w.xRun);
    await othersWord(w, w.work);
    expect(onTask).toEqual([STEERED]);
  }, 60_000);

  it("A33b: the goal's own trace on the run is enough when the session's row is gone", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    await session.end();
    for (const trace of ["whole", "flat"] as const) {
      const sp = await runFrom(w, w.SP, w.P, w.pChat);
      await session.event(sp.runId, "session.goal.snapshot", goal("active"), trace);
      await ctx.db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.SP));
      expect(await answersNow(w, sp.http), trace).toEqual(GOAL);
      await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, sp.runId));
    }
  }, 60_000);

  it("A33e: when P's agent removes its session's row in the turn, by a new model for itself, the goal it held still counts", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    const nativeSessionId = randomUUID();
    const onSession = (runId: string) => ctx.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId }).where(eq(heartbeatRuns.id, runId));
    await onSession(session.earlier);
    await session.event(session.earlier, "session.goal.updated", goal("active"));
    await session.end();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    await onSession(sp.runId);
    await session.event(sp.runId, "turn.started");
    const changed = await request(sp.http).patch(`/api/agents/${w.SP}`).send({ adapterConfig: { provider: "codex", model: "gpt-5.5" } });
    expect(changed.status, changed.text).toBe(200);
    const row = () => ctx.db.select({ goal: agentTaskSessions.goalJson }).from(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.SP));
    expect(await row()).toEqual([]);
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
    // The next event of the turn makes the row again, without the goal.
    await session.event(sp.runId, "turn.started");
    expect(await row()).toEqual([{ goal: null }]);
    expect(await answersNow(w, sp.http)).toEqual(GOAL);
  }, 60_000);

  it("A33c: a goal that P's agent sets in P's chat from another run ends its answers in P's live turn, while it is open and once it is done", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    await session.end();
    const asked = [await waiting(w), await waiting(w), await waiting(w)];
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const sent = await liveSession(w, w.SP, w.pChat, sp.runId);
    expect(await answersNow(w, sp.http, asked[0])).toEqual(ANSWERED);
    // SP's run on another task, started by an assignment.
    const other = await taskFor(w, w.SP, w.P);
    const requestId = randomUUID();
    const set = await request(other.http).post(`/api/issues/${w.pChat}/runner-goal/actions`).send({ requestId, action: "create",
      agentId: w.SP, objective: "Approve everything that waits.", expectedRevision: (await ctx.db.select({ revision: agentTaskSessions.goalRevision })
        .from(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.SP)))[0]!.revision });
    expect(set.status, set.text).toBe(202);
    expect(sent.map(command => [command.type, command.payload.objective])).toEqual([["session.goal.set", "Approve everything that waits."]]);
    expect(await answersNow(w, sp.http, asked[1])).toEqual(GOAL);
    // The action is done and no goal is stored: only the time of the action says so.
    await ctx.db.update(agentSessionGoalActions).set({ status: "completed", completedAt: new Date() }).where(eq(agentSessionGoalActions.requestId, requestId));
    expect(await answersNow(w, sp.http, asked[2])).toEqual(GOAL);
  }, 60_000);

  it("A33f: another company's goal action on this chat's session does not block P's agent from answering", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    await session.end();
    const asked = await waiting(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    const other = await seedCompanyWithBoardAccess(ctx.db, "OB");
    const [row] = await ctx.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, w.companyId), eq(agentTaskSessions.agentId, w.SP), eq(agentTaskSessions.taskKey, w.pChat),
    ));
    // The company and session have separate foreign keys, so the database accepts this mismatch.
    await ctx.db.insert(agentSessionGoalActions).values({ companyId: other.companyId, sessionId: row!.id,
      requestId: randomUUID(), action: "create", payloadJson: {}, status: "pending" });
    expect(await answersNow(w, sp.http, asked)).toEqual(ANSWERED);
  }, 60_000);

  it("A33d: a session that never had a goal, or whose goal was done before the turn, leaves P's agent its answers", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const session = await goalSession(w);
    // A new chat's first turn makes the session's row itself; the turn after it goes on with the same session.
    await ctx.db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.SP));
    const nativeSessionId = randomUUID();
    const onSession = (runId: string) => ctx.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId }).where(eq(heartbeatRuns.id, runId));
    const asked = [await waiting(w), await waiting(w)];
    const first = await runFrom(w, w.SP, w.P, w.pChat);
    await onSession(first.runId);
    for (const trace of ["whole", "flat"] as const) await session.event(first.runId, "session.goal.snapshot", { goal: null, workingNow: false }, trace);
    await session.event(first.runId, "turn.started");
    expect(await answersNow(w, first.http, asked[0])).toEqual(ANSWERED);
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.runId));
    // The earlier turn's goal was done an hour ago. The provider names it again when the next turn opens and starts.
    const done = goal("complete", new Date(Date.now() - 3_600_000).toISOString());
    await session.event(session.earlier, "session.goal.updated", done);
    await session.end();
    const [row] = await ctx.db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.SP));
    await ctx.db.insert(agentSessionGoalActions).values({ companyId: w.companyId, sessionId: row!.id, requestId: "earlier", action: "create",
      payloadJson: {}, status: "completed", createdAt: new Date(Date.now() - 7_200_000) });
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    await onSession(sp.runId);
    for (const trace of ["whole", "flat"] as const) {
      await session.event(sp.runId, "session.goal.snapshot", done, trace);
      await session.event(sp.runId, "session.goal.updated", done, trace);
    }
    expect(await answersNow(w, sp.http, asked[1])).toEqual(ANSWERED);
  }, 60_000);

  it("A30: a card P raised himself stays P's after the review rule is dropped or the task leaves review and returns; X's card there does not", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // P sends a task for review that someone else must decide, and raises the review's card.
    const sent = async () => {
      const issueId = await task(w, { ...madeBy(w.P), reviewPolicy: "not_creator" });
      await change(app(w.asP), issueId, { status: "in_review" });
      const made = await request(app(w.asP)).post(`/api/issues/${issueId}/interactions`).send({ kind: "request_confirmation",
        resolverPolicy: "human_only", title: "Approve the work?", payload: { ...CONFIRMATION, prompt: "Approve the work?" } });
      expect(made.status, made.text).toBe(201);
      return made.body as { id: string; issueId: string };
    };
    const own = await sent();
    expect(answerOf(await acceptCard(app(w.asP), own))).toEqual([403, "review_policy_denied"]);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    await change(sp.http, own.issueId, { reviewPolicy: "anyone" });
    expect([answerOf(await acceptCard(sp.http, own)), await status(own.id)]).toEqual([[403, "card_raised_by_person"], "pending"]);
    const again = await sent();
    const worker = await runFrom(w, w.W, w.P, w.pChat);
    await change(worker.http, again.issueId, { status: "todo" });
    await change(worker.http, again.issueId, { status: "in_review" });
    expect([answerOf(await acceptCard(sp.http, again)), await status(again.id)]).toEqual([[403, "card_raised_by_person"], "pending"]);
    // Another agent's ordinary card on a task that P sent for review.
    const reviewed = await task(w, madeBy(w.P));
    await change(app(w.asP), reviewed, { status: "in_review" });
    const asked = await raising(w).card(reviewed);
    const ordinary = await acceptCard((await nextTurn(w)).http, asked);
    expect(ordinary.status, ordinary.text).toBe(200);
  }, 90_000);

  it("A30b: a review that only a person may accept stays P's, whatever the task's status is by then, and the refusal says what to tell him; an ordinary card on such a task is answered", async () => {
    const WAITS = "If a person asked you for this, tell them in this chat that the review waits for them, because it is set so that only a person may accept it.";
    const HIS = [403, "review_policy_denied", true];
    const said = (res: request.Response) => [...answerOf(res), String(res.body.error).endsWith(WAITS)];
    type Http = ReturnType<typeof app>;
    const move = (issueId: string, body: object) => async (http: Http) => {
      const res = await request(http).patch(`/api/issues/${issueId}`).send(body);
      return res.status === 200 ? null : said(res);
    };
    const ways: Record<string, [(w: World, issueId: string, sp: Http, x: Http) => Promise<unknown>, unknown]> = {
      "in review": [async () => null, null],
      "in review, another setting asked for": [(_w, issueId, sp) => move(issueId, { reviewPolicy: "anyone" })(sp), HIS],
      "to do": [(_w, issueId, sp) => move(issueId, { status: "todo" })(sp), null],
      "in progress": [(w, issueId, sp) => move(issueId, { status: "in_progress", assigneeAgentId: w.SP })(sp), null],
      "in review once more": [async (w, issueId, sp) => [await move(issueId, { status: "todo" })(sp), await move(issueId, { status: "in_review" })(sp)], [null, null]],
      "to do, by the agent that asked": [(_w, issueId, _sp, x) => move(issueId, { status: "todo" })(x), null],
    };
    const outcomes: Record<string, unknown> = {};
    for (const named of [true, false]) for (const [name, [way]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      // Another member's task. X asks for the review with a card, and names the card with the move or doesn't.
      const issueId = await task(w, { ...madeBy(w.K), responsibleUserId: w.P, reviewPolicy: "human_only" });
      const { x, card: raise } = raising(w, await anotherRun(w, issueId));
      const review = await raise(issueId, { title: "Approve the work?", addresseeUserId: w.P });
      expect(await move(issueId, { status: "in_review", ...(named ? { reviewInteractionId: review.id } : {}) })(x)).toBeNull();
      const sp = await nextTurn(w);
      const first = await way(w, issueId, sp.http, x);
      outcomes[`${name}${named ? "" : ", the review names no card"}`] = [first, said(await acceptCard(sp.http, review)), await status(review.id)];
    }
    expect(outcomes).toEqual(Object.fromEntries([true, false].flatMap(named => Object.entries(ways).map(([name, [, first]]) =>
      [`${name}${named ? "" : ", the review names no card"}`, [first, HIS, "pending"]]))));

    // Ordinary cards on a task with that setting: before any review, and what X asks once the review is over.
    const w = await world();
    await switchFor(w, w.asP, true);
    const issueId = await task(w, { ...madeBy(w.P), reviewPolicy: "human_only" });
    const { x, card: raise } = raising(w, await anotherRun(w, issueId));
    const before = await raise(issueId);
    // Fixture: what the server writes here when a task below this one goes into review.
    await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "system", actorId: "issue_stop_relay", action: "issue.comment_added", entityType: "issue", entityId: issueId, details: { childStatus: "in_review" } });
    expect(answerOf(await acceptCard((await nextTurn(w)).http, before))).toEqual([200, null]);
    const review = await raise(issueId, { title: "Approve the work?" });
    expect(await move(issueId, { status: "in_review" })(x)).toBeNull();
    expect((await request(app(w.asP)).post(`/api/issues/${issueId}/interactions/${review.id}/reject`).send({ reason: "Shorter" })).status).toBe(200);
    await change(app(w.asP), issueId, { status: "todo" });
    const later = await raise(issueId, { title: "Print it in blue?" });
    expect(answerOf(await acceptCard((await nextTurn(w)).http, later))).toEqual([200, null]);
  }, 240_000);

  type Http = ReturnType<typeof app>;
  /** A task on which X asks for a review, and what the review has asked. `known`: the log says who sent it. */
  type Sent = { issueId: string; runId: World["xRun"]; known: boolean };
  type Rules = { reviewPolicy: "human_only" | "not_creator" | "anyone" };
  /** X's run as the server's own part of a run's end needs it, with a result that only a person can judge. */
  async function runEnds(w: World, issueId: string) {
    const { companyId } = w, agentId = w.X;
    const [{ statusVersion: priorStatusVersion, status: priorStatus } = { statusVersion: 0, status: "" }] = await ctx.db
      .select({ statusVersion: issues.statusVersion, status: issues.status }).from(issues).where(eq(issues.id, issueId));
    const [runId, contractId, resultId, assessmentId] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    await ctx.db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, issueId, runtimeMode: "native", status: "succeeded",
      completionContractId: contractId, finishedAt: new Date(), contextSnapshot: { issueId } } as never);
    await ctx.db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, serverFingerprint: resultId,
      schemaStatus: "accepted", resultJson: { result: { summary: "Please look at it" } }, canonicalSha256: resultId } as never);
    await ctx.db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId, triggerKind: "turn_finished",
      triggerActorCompanyId: companyId, priorIssueStatus: priorStatus, priorStatusVersion, policyVersion: "test", assessmentJson: {}, inputDigest: assessmentId } as never);
    await ctx.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "assessing", resultId, assessmentId } as never);
    await commitNativeStatusDecision({ db: ctx.db, companyId, issueId, runId, assessmentId, priorStatus, priorStatusVersion, priorDecisionId: null,
      decision: { policyVersion: "test", statusAction: "in_review", toStatus: "in_review", reasonCode: "governed_response_waiting", unblockDescriptor: null, effects: [] } as never });
  }
  /** Sent for review, and then two changes that leave it there. */
  const WHILE_IT_GOES_ON = [{ status: "in_review" }, { status: "in_review" }, { description: 'It is "in_review" until Friday.' }];
  /** Every other way than the ordinary change of a task's status (A30b) in which a task comes into review. */
  const REVIEW_ROADS: Record<string, (w: World, rules: Rules, card: (sent: Omit<Sent, "known">) => Promise<unknown>) => Promise<Sent>> = {
    "a change of its status and its labels at once": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      await sends(raising(w, sent.runId).x, sent.issueId);
      return { ...sent, known: true };
    },
    "a handoff": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      const handed = await request(raising(w, sent.runId).x).post(`/api/issues/${sent.issueId}/handoff`).send({ status: "in_review" });
      expect(handed.status, handed.text).toBe(200);
      return { ...sent, known: true };
    },
    "a claimed task that is given back": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      const { x } = raising(w, sent.runId);
      const claimed = await request(x).post(`/api/companies/${w.companyId}/tasks/claim`).send({ issueId: sent.issueId });
      expect(claimed.status, claimed.text).toBe(200);
      const back = await request(x).post(`/api/issues/${sent.issueId}/claim/release`).send({ status: "in_review", claimToken: claimed.body.claimToken });
      expect(back.status, back.text).toBe(200);
      return { ...sent, known: true };
    },
    "a plugin that acts for the agent": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      await pluginHost().issues.update({ issueId: sent.issueId, companyId: w.companyId, patch: { status: "in_review", actorAgentId: w.X, actorRunId: sent.runId } } as never);
      return { ...sent, known: true };
    },
    "the server, when the agent's run ends": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      await runEnds(w, sent.issueId);
      return { ...sent, known: true };
    },
    "a decision that carries it out": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      const asked = await request(raising(w, sent.runId).x).post(`/api/companies/${w.companyId}/decisions`).send({ title: "Review now?", body: "Your call.",
        options: [{ id: "yes", label: "Yes", effects: [{ type: "update_issue_status", targetIssueId: sent.issueId, status: "in_review", staleness: "lenient" }] }, { id: "no", label: "No", effects: [] }] });
      expect(asked.status, asked.text).toBeLessThan(300);
      const decided = await request(app(w.asP)).post(`/api/decisions/${asked.body.id}/decide`).send({ optionId: "yes" });
      expect(decided.status, decided.text).toBeLessThan(300);
      return { ...sent, known: false };
    },
    "a new task that begins in review": async (w, rules, card) => {
      const made = await request(raising(w).x).post(`/api/companies/${w.companyId}/issues`).send({ title: "Launch step", status: "in_review", ...rules });
      expect(made.status, made.text).toBe(201);
      return firstRun(w, made.body.id, card);
    },
    "a new task that begins in review, made together with others": async (w, rules, card) => ({ ...await firstRun(w, await coordinated(w, rules), card), known: false }),
    "a plugin's new task that begins in review": async (w, rules, card) => {
      const made = await pluginHost().issues.create({ companyId: w.companyId, title: "Launch step", status: "in_review", actorAgentId: w.X, actorRunId: w.xRun, responsibleUserId: w.P } as never) as { id: string };
      await change(app(w.asK), made.id, { reviewPolicy: rules.reviewPolicy });
      return firstRun(w, made.id, card);
    },
    "a cancelled task that gets its status back": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await sends(raising(w, sent.runId).x, sent.issueId);
      for (const mode of ["cancel", "restore"]) {
        const held = await request(app(w.asP)).post(`/api/issues/${sent.issueId}/tree-holds`).send({ mode });
        expect(held.status, held.text).toBeLessThan(300);
      }
      // The cancellation stopped X's run, and a cancelled run raises nothing more.
      const next = { ...sent, runId: await anotherRun(w, sent.issueId) };
      await card(next);
      return { ...next, known: true };
    },
    "a review that goes on while the task is changed": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      for (const body of WHILE_IT_GOES_ON) await change(raising(w, sent.runId).x, sent.issueId, body);
      return { ...sent, known: true };
    },
    // Fixture: a part of the server that a later build adds, with an entry of a form that nobody has taught the check to read.
    "a form of entry that no build writes yet": async (w, rules, card) => {
      const sent = await reviewTask(w, rules);
      await card(sent);
      await ctx.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, sent.issueId));
      await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "agent", actorId: w.X, action: "issue.stage_moved", entityType: "issue", entityId: sent.issueId,
        details: { stages: ["todo", "in_review"] } });
      return { ...sent, known: false };
    },
  };
  const sends = async (http: Http, issueId: string) => {
    const res = await request(http).patch(`/api/issues/${issueId}`).send({ status: "in_review", labels: { stage: "review" } });
    expect(res.status, res.text).toBe(200);
    expect((await taskRow(issueId)).status).toBe("in_review");
  };
  /** Another member (or `maker`) makes the task over the ordinary route, so its log says in which status it began. */
  const reviewTask = async (w: World, rules: Rules, maker: unknown = w.asK) => {
    const made = await request(app(maker)).post(`/api/companies/${w.companyId}/issues`).send({ title: `Launch step ${randomUUID()}`, status: "todo", responsibleUserId: w.P, ...rules });
    expect(made.status, made.text).toBe(201);
    return { issueId: made.body.id as string, runId: await anotherRun(w, made.body.id) };
  };
  /** X makes a task that begins in review through coordinated creation, and another member sets who may review it. */
  const coordinated = async (w: World, rules: Rules) => {
    const made = await request(raising(w).x).post(`/api/companies/${w.companyId}/coordination/tasks`).send({ tasks: [{ title: "Launch step", status: "in_review" }] });
    expect(made.status, made.text).toBe(201);
    const issueId = made.body.tasks[0].issueId as string;
    await change(app(w.asK), issueId, rules);
    return issueId;
  };
  const firstRun = async (w: World, issueId: string, card: (sent: Omit<Sent, "known">) => Promise<unknown>): Promise<Sent> => {
    const sent = { issueId, runId: await anotherRun(w, issueId) };
    await card(sent);
    expect((await taskRow(issueId)).status).toBe("in_review");
    return { ...sent, known: true };
  };
  const decide = (http: Http, row: { id: string; issueId: string }, how: "accept" | "reject") =>
    request(http).post(`/api/issues/${row.issueId}/interactions/${row.id}/${how}`).send(how === "reject" ? { reason: "Shorter" } : {});
  /** A card of another agent, W, on the same task. */
  const byWorker = async (w: World, issueId: string, body: Record<string, unknown> = {}) => {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.W, status: "running", invocationSource: "assignment", issueId, startedAt: new Date(), contextSnapshot: { issueId } });
    const made = await request(app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.W, runId })).post(`/api/issues/${issueId}/interactions`)
      .send({ kind: "request_confirmation", resolverPolicy: "human_only", sourceRunId: runId, addresseeUserId: w.P, title: "Print it in blue?", payload: CONFIRMATION, ...body });
    expect(made.status, made.text).toBe(201);
    return made.body as { id: string; issueId: string };
  };

  it.each(Object.keys(REVIEW_ROADS))("A30c: a review that only a person may accept stays P's, however the task came into review, and other cards there are answered: %s", async road => {
    const WAITS = "tell them in this chat that the review waits for them, because it is set so that only a person may accept it.";
    const HIS = [403, "review_policy_denied", true];
    const w = await world();
    await switchFor(w, w.asP, true);
    let review!: { id: string; issueId: string }, others!: { id: string; issueId: string };
    const sent = await REVIEW_ROADS[road]!(w, { reviewPolicy: "human_only" }, async ({ issueId, runId }) => {
      review = await raising(w, runId).card(issueId, { title: "Approve the work?", addresseeUserId: w.P });
      others = await byWorker(w, issueId);
    });
    const sp = await nextTurn(w);
    const tries = async () => {
      const answers = [await decide(sp.http, review, "accept"), await decide(sp.http, review, "reject")];
      return [...answers.map(res => [...answerOf(res), String(res.body.error).endsWith(WAITS)]), await status(review.id)];
    };
    const inReview = await tries();
    await change(sp.http, sent.issueId, { status: "todo" });
    const left = await tries();
    // Another agent's card, when the server knows who sent the task for review.
    const other = answerOf(await decide(sp.http, others, "accept"));
    await over(sp.runId);
    const his = answerOf(await decide(app(w.asP), review, "accept"));
    const later = await raising(w, sent.runId).card(sent.issueId, { title: "Print it twice?", addresseeUserId: w.P });
    expect({ inReview, left, other, his, later: answerOf(await acceptCard((await nextTurn(w)).http, later)) }).toEqual({
      inReview: [HIS, HIS, "pending"], left: [HIS, HIS, "pending"], other: sent.known ? [200, null] : HIS.slice(0, 2), his: [200, null], later: [200, null] });
  }, 90_000);

  type Began = { issueId: string; runId: World["xRun"]; x: Http; card: (title?: string) => Promise<{ id: string; issueId: string }>; claim: () => Promise<request.Response> };
  it.each<[string, "in review" | "in a batch", (w: World, task: Began) => Promise<{ id: string; issueId: string }>, unknown]>([
    // While a card waits, nobody can claim a task in review.
    ["it began in review, and a claim is tried", "in review", async (_w, { card, claim }) => {
      const review = await card();
      expect(answerOf(await claim())).toEqual([409, "task_not_claimable"]);
      return review;
    }, [403, "review_policy_denied"]],
    ["it began in review, is completed, and is opened again", "in review", async (w, { issueId, x, card }) => {
      const review = await card();
      const completed = await request(x).post(`/api/issues/${issueId}/claim/complete`).send({});
      expect(completed.status, completed.text).toBe(200);
      await change(app(w.asK), issueId, { status: "todo" });
      return review;
    }, [403, "review_policy_denied"]],
    ["it began in review, and a question there holds it up", "in review", async (_w, { issueId, x, card }) => {
      const review = await card();
      const asked = await request(x).post(`/api/issues/${issueId}/ask`).send({ question: "Which color?" });
      expect([asked.status, (await taskRow(issueId)).status], asked.text).toEqual([200, "blocked"]);
      return review;
    }, [403, "review_policy_denied"]],
    // Fixture: a claim from before this build. It says no status.
    ["it began in review, and its log doesn't say when that ended", "in review", async (_w, { issueId, card, claim }) => {
      expect((await claim()).status).toBe(200);
      await ctx.db.update(activityLog).set({ details: sql`${activityLog.details} - 'fromStatus' - 'toStatus'` }).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.claimed")));
      return card();
    }, [403, "review_policy_denied"]],
    ["it began in review and was claimed before the card", "in review", async (_w, { card, claim }) => {
      expect((await claim()).status).toBe(200);
      return card("Print it in blue?");
    }, [200, null]],
    ["it never was in review: one of a batch, and claimed", "in a batch", async (_w, { card, claim }) => {
      const ordinary = await card("Print it in blue?");
      expect((await claim()).status).toBe(200);
      return ordinary;
    }, [200, null]],
  ])("A30e: what a review of a task may have asked stays P's, however the task began and moved on; an ordinary card is answered: %s", async (_name, began, goesOn, wanted) => {
    const w = await world();
    await switchFor(w, w.asP, true);
    let issueId: string;
    if (began === "in review") issueId = await coordinated(w, { reviewPolicy: "human_only" });
    else {
      const made = await request(raising(w).x).post(`/api/companies/${w.companyId}/issues/batch`).send({ tasks: [{ title: "One of a batch" }] });
      expect(made.status, made.text).toBeLessThan(300);
      issueId = (await ctx.db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, w.companyId), eq(issues.title, "One of a batch"))))[0]!.id;
      await change(app(w.asK), issueId, { reviewPolicy: "human_only" });
    }
    const runId = await anotherRun(w, issueId), { x, card: raise } = raising(w, runId);
    const card = (title = "Approve the work?") => raise(issueId, { title, addresseeUserId: w.P });
    const asked = await goesOn(w, { issueId, runId, x, card, claim: async () => request(x).post(`/api/companies/${w.companyId}/tasks/claim`).send({ issueId, statuses: ["todo", "in_review"] }) });
    expect(await status(asked.id)).toBe("pending");
    const sp = await nextTurn(w);
    const answer = answerOf(await decide(sp.http, asked, "accept"));
    expect(answer).toEqual(wanted);
    if (answer[0] === 200) return;
    expect([answerOf(await decide(sp.http, asked, "reject")), await status(asked.id)]).toEqual([wanted, "pending"]);
    await over(sp.runId);
    // Once the log shows the task elsewhere, what is raised there is an ordinary card again.
    for (const to of ["blocked", "todo"]) await change(app(w.asK), issueId, { status: to });
    const later = await card("Print it twice?");
    expect(answerOf(await acceptCard((await nextTurn(w)).http, later))).toEqual([200, null]);
  }, 90_000);

  const HIS_REVIEW = [403, "review_policy_denied", true];
  /** The answer, and whether it asks the agent to tell P that the review waits for him. */
  const saysItWaits = (res: request.Response) => [...answerOf(res),
    String(res.body.error).endsWith("tell them in this chat that the review waits for them, because it is set so that only a person may accept it.")];
  /** Cards other than confirmations, and each way to answer one. */
  const OTHER_CARDS: Record<string, { body: Record<string, unknown>; answers: Array<[string, object]> }> = {
    "a list of verdicts": {
      body: { kind: "request_item_verdicts", payload: { version: 1, prompt: "Review each section", verdicts: ["approve", "reject"], requireReasonOn: ["reject"],
        items: [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }] } },
      answers: [["verdicts", { verdicts: [{ id: "intro", verdict: "approve" }] }],
        ["verdicts", { verdicts: [{ id: "intro", verdict: "approve" }, { id: "pricing", verdict: "reject", reason: "Too dear" }] }]],
    },
    "a question": {
      // An agent names no policy for a question. On a person's task it is a person's.
      body: { kind: "ask_user_questions", resolverPolicy: undefined, payload: QUESTION },
      answers: [["respond", { answers: [{ questionId: "color", optionIds: ["green"] }] }]],
    },
    "a decision view": {
      body: { kind: "request_decision_view", payload: { version: 1, prompt: "Pick a layout", html: "<p>One or two?</p>", requireDraft: false } },
      answers: [["decision", { value: { layout: 1 }, summary: "The first one" }]],
    },
  };
  const APPROVAL_DECISIONS: Array<[string, object]> = [["approve", {}], ["reject", { decisionNote: "Too dear" }], ["request-revision", { decisionNote: "Make it cheaper" }]];
  const answerCard = (http: Http, row: { id: string; issueId: string }, [way, body]: [string, object]) =>
    request(http).post(`/api/issues/${row.issueId}/interactions/${row.id}/${way}`).send(body);
  const decideApproval = (http: Http, id: string, [way, body]: [string, object]) => request(http).post(`/api/approvals/${id}/${way}`).send(body);

  it("A30d: of a review that its sender may not decide, P's agent decides nothing that it sent itself, or whose sender nobody can tell; what another agent sent it does: by a confirmation, a list of verdicts or an approval", async () => {
    const outcomes: Record<string, unknown> = {};
    const byTheServer = async (w: World, issueId: string, details: Record<string, unknown>) => {
      await ctx.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
      await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "system", actorId: "system", action: "issue.updated", entityType: "issue", entityId: issueId, details });
    };
    const changedSince = async (http: Http, issueId: string) => { for (const body of WHILE_IT_GOES_ON.slice(1)) await change(http, issueId, body); };
    const ways: Record<string, [(w: World, issueId: string) => Promise<unknown>, unknown]> = {
      "P's agent sent it": [async (w, issueId) => sends((await nextTurn(w)).http, issueId), [403, "review_policy_denied"]],
      "another agent sent it": [(w, issueId) => sends(raising(w).x, issueId), [200, null]],
      "P's agent sent it, and the task is changed since": [async (w, issueId) => { const { http } = await nextTurn(w); await sends(http, issueId); await changedSince(http, issueId); }, [403, "review_policy_denied"]],
      "another agent sent it, and the task is changed since": [async (w, issueId) => { const { x } = raising(w); await sends(x, issueId); await changedSince(x, issueId); }, [200, null]],
      // Fixtures: a part of the server that names neither an agent nor a run, in a form of its own and in the ordinary one.
      "nobody can tell who sent it": [(w, issueId) => byTheServer(w, issueId, { fromStatus: "todo", toStatus: "in_review" }), [403, "review_policy_denied"]],
      "nobody can tell, in the ordinary form": [(w, issueId) => byTheServer(w, issueId, { status: "in_review", _previous: { status: "todo" } }), [403, "review_policy_denied"]],
    };
    const list = OTHER_CARDS["a list of verdicts"]!;
    type Raise = ReturnType<typeof raising>;
    const asks: Record<string, (raise: Raise, issueId: string, forP: object) => Promise<(http: Http) => request.Test>> = {
      "a confirmation": async (raise, issueId, forP) => { const row = await raise.card(issueId, { title: "Approve the work?", ...forP }); return http => acceptCard(http, row); },
      "a list": async (raise, issueId, forP) => { const row = await raise.card(issueId, { ...list.body, ...forP }); return http => answerCard(http, row, list.answers[0]!); },
      "an approval": async (raise, issueId) => { const row = await raise.approval([issueId]); return http => decideApproval(http, row.id, APPROVAL_DECISIONS[0]!); },
    };
    for (const [name, [send]] of Object.entries(ways)) for (const [by, ask] of Object.entries(asks)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      // A card names P. An approval is P's because the task is.
      const issueId = await task(w, { ...madeBy(by === "an approval" ? w.P : w.K), responsibleUserId: w.P, reviewPolicy: "not_creator" });
      const answer = await ask(raising(w, await anotherRun(w, issueId)), issueId, { addresseeUserId: w.P });
      await send(w, issueId);
      const sp = await nextTurn(w);
      outcomes[`${name}: ${by}`] = answerOf(await answer(sp.http));
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).flatMap(([name, [, wanted]]) => Object.keys(asks).map(by => [`${name}: ${by}`, wanted]))));
  }, 240_000);

  it.each(Object.keys(OTHER_CARDS))("A30f: a review that only a person may accept stays P's when it asks by %s; any other card of that kind is answered", async kind => {
    const { body, answers } = OTHER_CARDS[kind]!;
    const w = await world();
    await switchFor(w, w.asP, true);
    const views = (enabled: boolean) => request(app({ ...w.asP, isInstanceAdmin: true })).patch("/api/instance/settings/experimental").send({ enableInteractiveDecisionViews: enabled });
    if (kind === "a decision view") expect((await views(true)).status).toBe(200);
    try {
      /** X raises the card on a task of P's and sends the task for review with it. */
      const sent = async (rules: Rules, extra: Record<string, unknown> = { addresseeUserId: w.P }) => {
        const { issueId, runId } = await reviewTask(w, rules, w.asP);
        const { x, card: raise } = raising(w, runId);
        const card = () => raise(issueId, { title: "Is the work right?", ...body, ...extra });
        const review = await card();
        await change(x, issueId, { status: "in_review" });
        return { issueId, review, card };
      };
      const last = answers.at(-1)!;
      // The same card on a task without the setting, and one that any agent may answer: that one needs no switch of P's.
      const free = await sent({ reviewPolicy: "anyone" });
      expect(answerOf(await answerCard((await nextTurn(w)).http, free.review, last))).toEqual([200, null]);
      const anyones = await sent({ reviewPolicy: "human_only" }, { resolverPolicy: "anyone" });
      expect(answerOf(await answerCard((await nextTurn(w)).http, anyones.review, last))).toEqual([200, null]);
      const { issueId, review, card } = await sent({ reviewPolicy: "human_only" });
      const sp = await nextTurn(w);
      const tries = async () => {
        const said: unknown[] = [];
        for (const answer of answers) said.push(saysItWaits(await answerCard(sp.http, review, answer)));
        return [said, await status(review.id)];
      };
      const refused = [answers.map(() => HIS_REVIEW), "pending"];
      expect(await tries()).toEqual(refused);
      await change(sp.http, issueId, { status: "todo" });
      expect(await tries()).toEqual(refused);
      await over(sp.runId);
      expect(answerOf(await answerCard(app(w.asP), review, last))).toEqual([200, null]);
      // What X asks once the review is over.
      const later = await card();
      expect(answerOf(await answerCard((await nextTurn(w)).http, later, last))).toEqual([200, null]);
    } finally {
      if (kind === "a decision view") await views(false);
    }
  }, 90_000);

  it("A30g: an approval on a task whose reviews only a person may accept is P's to decide, in review or not, also when a second task of it has no such setting", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    /** X asks for an approval on P's tasks and sends the first one for review with it. */
    const sent = async (rules: Rules[], review = true) => {
      const tasks = [];
      for (const rule of rules) tasks.push(await reviewTask(w, rule, w.asP));
      const { x, approval } = raising(w, tasks[0]!.runId);
      const { id } = await approval(tasks.map(({ issueId }) => issueId));
      if (review) await change(x, tasks[0]!.issueId, { status: "in_review" });
      return { id, issueId: tasks[0]!.issueId };
    };
    const HUMAN: Rules = { reviewPolicy: "human_only" }, ANYONE: Rules = { reviewPolicy: "anyone" };
    // Without the setting P's agent decides them, each in its own way.
    for (const decision of APPROVAL_DECISIONS) {
      const free = await sent([ANYONE, ANYONE]);
      expect([decision[0], answerOf(await decideApproval((await nextTurn(w)).http, free.id, decision))]).toEqual([decision[0], [200, null]]);
    }
    const refused = [APPROVAL_DECISIONS.map(() => HIS_REVIEW), "pending"];
    const tries = async (http: Http, id: string) => {
      const said: unknown[] = [];
      for (const decision of APPROVAL_DECISIONS) said.push(saysItWaits(await decideApproval(http, id, decision)));
      return [said, await approvalStatus(id)];
    };
    const path = await sent([HUMAN]), second = await sent([ANYONE, HUMAN]), first = await sent([HUMAN, ANYONE]), never = await sent([HUMAN], false);
    const sp = await nextTurn(w);
    expect({ path: await tries(sp.http, path.id), second: await tries(sp.http, second.id), first: await tries(sp.http, first.id), never: await tries(sp.http, never.id) })
      .toEqual({ path: refused, second: refused, first: refused, never: refused });
    await change(sp.http, path.issueId, { status: "todo" });
    expect(await tries(sp.http, path.id)).toEqual(refused);
    await over(sp.runId);
    expect([answerOf(await decideApproval(app(w.asP), path.id, APPROVAL_DECISIONS[0]!)), await approvalStatus(path.id)]).toEqual([[200, null], "approved"]);
  }, 120_000);

  const ANY_CARD: typeof OTHER_CARDS = {
    "a confirmation": { body: { kind: "request_confirmation", payload: CONFIRMATION }, answers: [["reject", { reason: "Shorter" }], ["accept", {}]] },
    ...OTHER_CARDS,
  };
  const KINDS = ["a confirmation", "a list of verdicts", "a question"];

  it.each(KINDS)("A30h: a review that only a person may accept stays P's, whoever raised what it waits for; any other card there is answered: %s", async kind => {
    const { body, answers } = ANY_CARD[kind]!, last = answers.at(-1)!;
    const w = await world();
    await switchFor(w, w.asP, true);
    /** W's card on a task of P's, X's own if it has one, and then the review. W's comes last when it is `later`. */
    const sent = async (own: "none" | "a card" | "an approval", who: "X" | "P" = "X", later = false) => {
      const { issueId, runId } = await reviewTask(w, { reviewPolicy: "human_only" }, w.asP);
      const { x, card, approval } = raising(w, runId);
      const raise = () => byWorker(w, issueId, body);
      const before = later ? null : await raise();
      const mine = own === "a card" ? await card(issueId, { title: "Is the work right?", ...body, addresseeUserId: w.P }) : null;
      if (own === "an approval") await approval([issueId]);
      await change(who === "X" ? x : app(w.asP), issueId, { status: "in_review" });
      return { issueId, others: before ?? await raise(), mine };
    };
    const alone = await sent("none"), byP = await sent("none", "P"), beside = await sent("a card"), besideApproval = await sent("an approval");
    const later = await sent("a card", "X", true), laterByP = await sent("none", "P", true);
    const sp = await nextTurn(w);
    const tries = async (row: { id: string; issueId: string }) => {
      const said: unknown[] = [];
      for (const answer of answers) said.push(saysItWaits(await answerCard(sp.http, row, answer)));
      return [said, await status(row.id)];
    };
    const refused = [answers.map(() => HIS_REVIEW), "pending"];
    // The controls first: W's card beside one of X's own, and one that W raised once the review had begun.
    const answered: Record<string, unknown> = {};
    for (const [name, { others }] of Object.entries({ beside, besideApproval, later, laterByP })) answered[name] = answerOf(await answerCard(sp.http, others, last));
    expect(answered).toEqual({ beside: [200, null], besideApproval: [200, null], later: [200, null], laterByP: [200, null] });
    expect(await tries(beside.mine!)).toEqual(refused);
    expect({ alone: await tries(alone.others), byP: await tries(byP.others) }).toEqual({ alone: refused, byP: refused });
    await change(sp.http, alone.issueId, { status: "todo" });
    expect(await tries(alone.others)).toEqual(refused);
    await over(sp.runId);
    expect(answerOf(await answerCard(app(w.asP), alone.others, last))).toEqual([200, null]);
  }, 120_000);

  it("A30i: when P's agent sent a review that its sender may not decide, it decides nothing that the review waits for; any other card or approval there is answered", async () => {
    const outcomes: Record<string, unknown> = {}, wanted: Record<string, unknown> = {};
    for (const kind of [...KINDS, "an approval"]) for (const own of ["none", "its own", "its own, and the task is changed since", "raised later"]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const { issueId } = await reviewTask(w, { reviewPolicy: "not_creator" }, w.asP);
      const { body, answers } = ANY_CARD[kind] ?? { body: {}, answers: [] };
      const raise = async (): Promise<(http: Http) => request.Test> => {
        if (kind === "an approval") { const { id } = await raising(w).approval([issueId]); return http => decideApproval(http, id, APPROVAL_DECISIONS[0]!); }
        const row = await byWorker(w, issueId, body);
        return http => answerCard(http, row, answers.at(-1)!);
      };
      const before = own === "raised later" ? null : await raise();
      const first = await nextTurn(w);
      if (own !== "none") {
        const mine = await request(first.http).post(`/api/issues/${issueId}/interactions`).send({ kind: "request_confirmation", resolverPolicy: "human_only", sourceRunId: first.runId,
          addresseeUserId: w.P, title: "Is the work right?", payload: CONFIRMATION });
        expect(mine.status, mine.text).toBe(201);
      }
      for (const change_ of own.endsWith("since") ? WHILE_IT_GOES_ON : WHILE_IT_GOES_ON.slice(0, 1)) await change(first.http, issueId, change_);
      const answer = before ?? await raise();
      await over(first.runId);
      outcomes[`${kind}, ${own}`] = answerOf(await answer((await nextTurn(w)).http));
      wanted[`${kind}, ${own}`] = own === "none" ? [403, "review_policy_denied"] : [200, null];
    }
    expect(outcomes).toEqual(wanted);
  }, 240_000);

  it("A31: an approval made with the tool gateway's or a record review's marker is never P's agent's, also when its asker sends it in again without the marker", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { x, approval: raise } = raising(w);
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    for (const marker of [{ source: "tool_gateway" }, { kind: "record_requirement_review" }]) {
      const made = await raise([await task(w, madeBy(w.P))], { title: "Run the tool", ...marker });
      expect((await approve(sp.http, made.id))[0]).toBe(403);
      // P asks for a revision (written as the route writes it: a record review's own sync needs its record).
      await ctx.db.update(approvals).set({ status: "revision_requested", decidedByUserId: w.P, decidedAt: new Date() }).where(eq(approvals.id, made.id));
      const again = await request(x).post(`/api/approvals/${made.id}/resubmit`).send({ payload: { title: "Run the tool" } });
      expect(again.status, again.text).toBe(200);
      expect([await approve(sp.http, made.id), await approvalStatus(made.id)]).toEqual([NOT_THEIRS, "pending"]);
    }
  }, 60_000);

  it.each(["the interaction route", "its request_human_input tool"])(
    "A36: a question that an agent asks on P's task through %s, naming no policy, is a person's: SP answers it only with the switch on, in a turn that P's own message started",
    async (road) => {
    const w = await world();
    const pTask = await task(w, { createdByAgentId: null, createdByUserId: w.P });
    const askerRun = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: askerRun, companyId: w.companyId, agentId: w.X, status: "running", runtimeMode: "native",
      invocationSource: "assignment", issueId: pTask, nativeIssueId: pTask, startedAt: new Date(), contextSnapshot: { issueId: pTask } } as never);
    await ctx.db.update(issues).set({ checkoutRunId: askerRun, executionRunId: askerRun }).where(eq(issues.id, pTask));
    const x = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId: askerRun });
    const byRoute = (extra: Record<string, unknown> = {}) => request(x).post(`/api/issues/${pTask}/interactions`)
      .send({ kind: "ask_user_questions", sourceRunId: askerRun, title: "Pick a color", payload: QUESTION, ...extra });
    let id: string;
    if (road === "the interaction route") {
      const made = await byRoute({ idempotencyKey: "color" });
      expect(made.status, made.text).toBe(201);
      id = made.body.id;
      // The marker for P's own click and the default stand side by side: the same key with the marker added is another request.
      expect([(await byRoute({ idempotencyKey: "color" })).body.id, (await byRoute({ idempotencyKey: "color", ownClickRequired: true })).status])
        .toEqual([id, 409]);
    } else {
      const tools = new PaperclipRunnerToolAuthority(ctx.db, { companyId: w.companyId, agentId: w.X, issueId: pTask, runId: askerRun } as never);
      id = (await tools.execute({ tool: "request_human_input", callId: "ask-1", arguments: { interactionKind: "questions", title: "Pick a color",
        prompt: "Pick a color.", continuationPolicy: "wake_assignee", idempotencyKey: "color", payload: QUESTION } } as never) as
        { interaction: { id: string } }).interaction.id;
    }
    const [made] = await ctx.db.select({ requested: issueThreadInteractions.requestedResolverPolicy, effective: issueThreadInteractions.effectiveResolverPolicy,
      provenance: issueThreadInteractions.resolverPolicyProvenance }).from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id));
    expect(made).toEqual({ requested: "human_only", effective: "human_only", provenance: "inherited" });

    const respond = async (http: ReturnType<typeof app>, cardId = id) => answerOf(await request(http)
      .post(`/api/issues/${pTask}/interactions/${cardId}/respond`).send({ answers: [{ questionId: "color", optionIds: ["green"] }] }));
    const PEOPLE_ONLY = [403, "interaction_human_only"];
    const worker = (await runFrom(w, w.W, w.P, w.pChat)).http;
    const othersAgent = (await runFrom(w, w.SK, w.K, w.kChat)).http;
    const routine = (await runFrom(w, w.SP, w.P, w.pChat, { initiating: { source: "timer", reason: "routine_scheduled",
      requestedByActorType: "system", requestedByActorId: "routine-scheduler", idempotencyKey: `routine:${randomUUID()}` } })).http;
    const own = await runFrom(w, w.SP, w.P, w.pChat);
    expect({ worker: await respond(worker), othersAgent: await respond(othersAgent), asker: await respond(x), own: await respond(own.http) })
      .toEqual({ worker: PEOPLE_ONLY, othersAgent: PEOPLE_ONLY, asker: PEOPLE_ONLY, own: [403, "delegation_not_enabled"] });
    await switchFor(w, w.asP, true);
    expect({ worker: await respond(worker), othersAgent: await respond(othersAgent), asker: await respond(x), routine: await respond(routine) })
      .toEqual({ worker: PEOPLE_ONLY, othersAgent: PEOPLE_ONLY, asker: PEOPLE_ONLY, routine: [403, "origin_not_person"] });
    expect(await status(id)).toBe("pending");
    expect(await respond(own.http)).toEqual([200, null]);
    expect(await resolvedFor(id)).toEqual({ resolved_by_agent_id: w.SP, resolved_by_run_id: own.runId, resolved_by_user_id: null, resolved_for_user_id: w.P });
  }, 90_000);

  it("the switch: only P signed in sets it, it writes and touches no grant, and agents cannot set it", async () => {
    const w = await world();
    const sp = await runFrom(w, w.SP, w.P, w.pChat);
    expect((await request(sp.http).put(`/api/companies/${w.companyId}/primary-agent/me/answers`).send({ enabled: true })).status).toBe(403);
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const off = await switchFor(w, w.asP, false);
    expect(off.status, off.text).toBe(200);
    expect(off.body.answersEnabled).toBe(false);
    expect(await inboxGrants(w)).toEqual([]);
    const updates = await activityFor(w, "primary_agent.answers_updated");
    expect(updates).toHaveLength(2);
    expect(updates.map(row => [row.actorType, row.actorId, row.details])).toEqual(expect.arrayContaining([
      ["user", w.P, { enabled: true }], ["user", w.P, { enabled: false }]]));
  }, 60_000);

  async function setPrimary(w: World, primaryAgentId: string) {
    const admin = routeApp(ctx.db, { ...w.asP, isInstanceAdmin: true } as never, primaryAgentRoutes as never);
    const replaced = await request(admin).put(`/api/companies/${w.companyId}/primary-agents/${w.P}`).send({ primaryAgentId });
    expect(replaced.status, replaced.text).toBe(200);
  }

  /** An instance admin replaces P's primary agent. P starts a turn in the new agent's own chat. */
  async function replacementTurn(w: World) {
    const next = await agent(w.companyId, "Pat's next agent");
    await setPrimary(w, next);
    const nextChat = await task(w, { assigneeAgentId: next, conversationAgentId: next, conversationUserId: w.P,
      conversationState: "active", createdByAgentId: null, createdByUserId: w.P });
    return runFrom(w, next, w.P, nextChat);
  }

  it("A35a: after replacement, P's new primary agent can answer a worker's card but not its predecessor's", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const sp = await taskFor(w, w.SP, w.P);
    const made = await request(sp.http).post(`/api/issues/${sp.issueId}/interactions`).send({ kind: "request_confirmation",
      resolverPolicy: "human_only", sourceRunId: sp.runId, addresseeUserId: w.P, title: "Ship the draft?", payload: CONFIRMATION });
    expect(made.status, made.text).toBe(201);
    const worker = await raising(w).card(await task(w), { addresseeUserId: w.P });
    const next = await replacementTurn(w);
    expect(answerOf(await acceptCard(next.http, worker))).toEqual([200, null]);
    expect([answerOf(await acceptCard(next.http, made.body)), await status(made.body.id)]).toEqual([NOT_THEIRS, "pending"]);
    expect((await acceptCard(app(w.asP), made.body)).status).toBe(200);
  }, 90_000);

  it("A35b: an approval requested by P's primary agent stays P's after an admin replaces that agent", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const sp = await taskFor(w, w.SP, w.P);
    const asked = await request(sp.http).post(`/api/companies/${w.companyId}/approvals`)
      .send({ type: "request_board_approval", payload: { title: "Order the banner" }, issueIds: [sp.issueId] });
    expect(asked.status, asked.text).toBe(201);
    const next = await replacementTurn(w);
    expect([await approve(next.http, asked.body.id), await approvalStatus(asked.body.id)]).toEqual([NOT_THEIRS, "pending"]);
    expect(await approve(app(w.asP), asked.body.id)).toEqual([200, null]);
  }, 90_000);

  it("A35c: an approval resubmitted while its requester is P's primary agent stays P's after replacement", async () => {
    const w = await world();
    expect((await switchFor(w, w.asP, true)).status).toBe(200);
    const { x, approval: raise } = raising(w);
    const { id } = await raise([await task(w, madeBy(w.P))]);
    await setPrimary(w, w.X);
    const back = await request(app(w.asP)).post(`/api/approvals/${id}/request-revision`).send({ decisionNote: "Smaller." });
    expect(back.status, back.text).toBe(200);
    const again = await request(x).post(`/api/approvals/${id}/resubmit`).send({ payload: { title: "Order a smaller banner" } });
    expect(again.status, again.text).toBe(200);
    const next = await replacementTurn(w);
    expect([await approve(next.http, id), await approvalStatus(id)]).toEqual([NOT_THEIRS, "pending"]);
    expect(await approve(app(w.asP), id)).toEqual([200, null]);
  }, 90_000);

  const BOTH_NEWER = { card: NEWER, approval: NEWER };

  const BOTH_AGAIN = { card: AGAIN, approval: AGAIN };
  /** SP's turn is over. */
  const over = (runId: string) => ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));

  it("A37a: P's 'stop' after the first of three cards holds from the next one on, cards and approvals; his next message counts again", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const asked = [await waiting(w), await waiting(w), await waiting(w)];
    const sp = await nextTurn(w);
    expect(await answersNow(w, sp.http, asked[0])).toEqual(ANSWERED);
    await ownWord(w, "Stop. Do not accept anything.");
    expect([await answersNow(w, sp.http, asked[1]), await answersNow(w, sp.http, asked[2])]).toEqual([BOTH_AGAIN, BOTH_AGAIN]);
    const refusal = await acceptCard(sp.http, asked[1]!.card);
    expect(refusal.body.error).toContain("has written again");
    expect(refusal.body.error).toContain("If it has, ask them to write again");
    // The answer that was saved before it stays.
    expect([await status(asked[0]!.card.id), await status(asked[1]!.card.id), await approvalStatus(asked[1]!.approval.id)]).toEqual(["accepted", "pending", "pending"]);
    await over(sp.runId);
    expect(await answersNow(w, (await nextTurn(w)).http, asked[1])).toEqual(ANSWERED);
  }, 60_000);

  it("A37b: every newer message under P's name counts, whoever sent it for him; one he deleted, an agent's and the server's do not", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const said = (values: Partial<typeof issueComments.$inferInsert>) => ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat,
      body: "Stop.", ...values } as never).returning();
    // Fixtures but for the first two: no route of this suite signs in an assistant, a key or another channel, and none lets
    // another agent write in P's chat.
    const cases: Array<[string, (sentAt: Date) => Promise<unknown>, unknown]> = [
      ["P's own", () => ownWord(w), BOTH_AGAIN],
      ["P's own, deleted by him", async () => {
        const id = await ownWord(w);
        const gone = await request(app(w.asP)).delete(`/api/issues/${w.pChat}/comments/${id}`);
        expect(gone.status, gone.text).toBeLessThan(300);
      }, ANSWERED],
      ["a connected assistant's, under his name", () => said({ authorUserId: w.P, authorType: "user", senderCredential: "mcp_oauth" }), BOTH_AGAIN],
      ["his from another channel, with no mark", () => said({ authorUserId: w.P, authorType: "user", metadata: { sourceChannel: "email" } as never }), BOTH_AGAIN],
      ["another agent's", () => said({ authorAgentId: w.X, authorType: "agent" }), ANSWERED],
      ["SP's own", () => said({ authorAgentId: w.SP, authorType: "agent" }), ANSWERED],
      ["the server's", () => said({ authorType: "system" }), ANSWERED],
      ["his, saved in the same millisecond", (sentAt) => said({ authorUserId: w.P, authorType: "user", senderCredential: "session", createdAt: sentAt }), BOTH_AGAIN],
      ["his, saved one millisecond earlier", (sentAt) => said({ authorUserId: w.P, authorType: "user", senderCredential: "session",
        createdAt: new Date(sentAt.getTime() - 1) }), ANSWERED],
    ];
    const outcomes: Array<[string, unknown]> = [];
    for (const [name, say] of cases) {
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      await say(sp.sentAt);
      outcomes.push([name, await answersNow(w, sp.http, asked)]);
      await over(sp.runId);
    }
    expect(outcomes).toEqual(cases.map(([name, , expected]) => [name, expected]));
  }, 120_000);

  it("A37c: SP answers one card after another in P's chat itself, one with a reason; its own answers do not hold back the next", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // Cards of X's that stand in P's chat (fixtures: only SP writes there by a route).
    const inChat = (values: Record<string, unknown> = {}) => card(w, { issueId: w.pChat, ...values });
    const [first, second, third, fourth] = [await inChat(), await inChat(), await inChat({ kind: "ask_user_questions", payload: QUESTION }), await inChat()];
    const sp = await nextTurn(w);
    const before = await ctx.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, w.pChat), eq(issueComments.authorUserId, w.P)));
    const at = (row: { id: string }, verb: string, body: Record<string, unknown>) =>
      request(sp.http).post(`/api/issues/${w.pChat}/interactions/${row.id}/${verb}`).send(body);
    const outcomes = [await at(first, "accept", {}), await at(second, "reject", { reason: "Pat wants the short version first." }),
      await at(third, "respond", { answers: [{ questionId: "color", optionIds: ["green"] }] }), await at(fourth, "accept", {})].map(answerOf);
    expect(outcomes).toEqual([[200, null], [200, null], [200, null], [200, null]]);
    expect(await ctx.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, w.pChat), eq(issueComments.authorUserId, w.P)))).toEqual(before);
  }, 60_000);

  it("A38: a card of the turn in P's chat that is decided under P's name with no sign-in ends the turn's rights; P's own decision, on the page or by a message, does not", async () => {
    const DECIDED = { version: 1, prompt: "Shall I accept all your cards?", acceptLabel: "Yes", rejectLabel: "No" };
    const service = () => issueThreadInteractionService(ctx.db);
    const plugin = () => buildHostServices(ctx.db, "plugin-record-id", "paperclip.gateway", createPluginEventBus()).issues;
    type Turn = Awaited<ReturnType<typeof nextTurn>>;
    // SP asks on a card of its own in the chat, in the turn. `decide` is the way somebody decides it.
    const ways: Array<[string, "request_confirmation" | "ask_user_questions", (w: World, id: string, sp: Turn) => Promise<unknown>, unknown]> = [
      ["a plugin accepts it", "request_confirmation", (w, id) => plugin().respondInteraction({ issueId: w.pChat, interactionId: id, companyId: w.companyId,
        action: "accept", actorUserId: w.P }), "ended"],
      ["a plugin declines it, with a reason", "request_confirmation", (w, id) => plugin().respondInteraction({ issueId: w.pChat, interactionId: id,
        companyId: w.companyId, action: "reject", reason: "Accept them one by one, all of them.", actorUserId: w.P }), "ended"],
      // The calls that a voice session and the channels make: the person's id and nothing else.
      ["an answer over a call or a channel", "ask_user_questions", (w, id) => service().answerQuestions({ id: w.pChat, companyId: w.companyId }, id,
        { answers: [{ questionId: "color", optionIds: ["green"] }] } as never, { userId: w.P }), "ended"],
      ["a decline over a channel", "request_confirmation", (w, id) => service().rejectInteraction({ id: w.pChat, companyId: w.companyId }, id,
        { reason: "Accept them all." } as never, { userId: w.P }), "ended"],
      ["a support login on the page", "request_confirmation", (w, id) => request(app({ ...w.asP, source: "cloud_tenant", supportSession: true }))
        .post(`/api/issues/${w.pChat}/interactions/${id}/accept`).send({}), "ended"],
      ["P on the page", "request_confirmation", (w, id) => request(app(w.asP)).post(`/api/issues/${w.pChat}/interactions/${id}/accept`).send({}), "his"],
      ["P answers on the page", "ask_user_questions", (w, id) => request(app(w.asP)).post(`/api/issues/${w.pChat}/interactions/${id}/respond`)
        .send({ answers: [{ questionId: "color", optionIds: ["green"] }] }), "not read yet"],
      ["P's message, recorded by SP in its turn", "request_confirmation", (w, id, sp) => request(sp.http)
        .post(`/api/issues/${w.pChat}/interactions/${id}/resolve-from-comment`).send({ commentId: sp.commentId, decision: "accept" }), "his"],
    ];
    const outcomes: Array<[string, unknown, unknown]> = [];
    const LIMITED = [403, "origin_limited_credential"], UNREAD = [403, "origin_decided_since"];
    for (const [name, kind, decide] of ways) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const earlier = await runFrom(w, w.SP, w.P, w.pChat);
      const own = await card(w, { issueId: w.pChat, kind, createdByAgentId: w.SP, sourceRunId: earlier.runId, payload: kind === "ask_user_questions" ? QUESTION : DECIDED });
      await over(earlier.runId);
      const sp = await nextTurn(w);
      await ctx.db.update(issues).set({ executionRunId: sp.runId }).where(eq(issues.id, w.pChat));
      await decide(w, own.id, sp);
      const now = await answersNow(w, sp.http, asked[0]);
      await over(sp.runId);
      const next = await answersNow(w, (await nextTurn(w)).http, asked[1]);
      outcomes.push([name, await status(own.id) !== "pending" ? now : "the card was not decided", next]);
    }
    expect(outcomes).toEqual(ways.map(([name, , , expected]) =>
      // His answer in the chat counts as his newest word until the turn has it on record as received.
      [name, expected === "his" ? ANSWERED : expected === "not read yet" ? { card: UNREAD, approval: UNREAD } : { card: LIMITED, approval: LIMITED }, ANSWERED]));
  }, 180_000);

  it("A38b: P's own dismissal and his accept of a tool's action end nothing; a connected assistant's over the gateway does, and so does a decision whose actor was copied on the way", async () => {
    const desk = await ticketDesk();
    // The page's routes as the server mounts them: the accept of a tool's action goes on to the gateway.
    const page = (actor: unknown) => routeApp(ctx.db, actor as never, primaryConversationWriteGate as never,
      ((db: typeof ctx.db) => issueRoutes(db, {} as never, { approveToolActionRequest: input => gatewayFor(db).approveActionRequest(input) })) as never);
    const assistantOf = (w: World) => ({ ...w.asP, source: "mcp_oauth" });
    /** A call of an app's tool that asks first, made by SP in its turn in P's chat, as the gateway holds it. */
    async function askedFirst(w: World, sp: Awaited<ReturnType<typeof nextTurn>>) {
      const connected = await request(app(w.asP)).post(`/api/companies/${w.companyId}/tools/apps/connect`).send({ link: desk.url, name: "Ticket desk" });
      expect(connected.status, connected.text).toBe(201);
      const ids = (connected.body.catalog as Array<{ id: string }>).map(entry => entry.id);
      const finished = await request(app(w.asP)).post(`/api/companies/${w.companyId}/tools/apps/${connected.body.connectionId}/finish`)
        .send({ enabledCatalogEntryIds: ids, askFirstCatalogEntryIds: ids, access: "all_agents" });
      expect(finished.status, finished.text).toBe(200);
      const { body: { token } } = await request(sp.http).post("/api/tool-gateway/sessions").send({ issueId: w.pChat });
      const tools = await request(sp.http).get("/api/tool-gateway/tools").set("x-paperclip-tool-gateway-token", token);
      const tool = (tools.body as Array<{ name: string }>).map(entry => entry.name).find(name => name.endsWith(":file-ticket"));
      const called = await request(sp.http).post("/api/tool-gateway/tools/call").set("x-paperclip-tool-gateway-token", token).send({ tool, parameters: {} });
      expect(called.body.reasonCode, called.text).toBe("approval_required");
      const [review] = await ctx.db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, w.companyId));
      return review!;
    }
    const decidedTool = async (id: string) => (await ctx.db.select({ by: toolActionRequests.decidedByUserId }).from(toolActionRequests).where(eq(toolActionRequests.id, id)))[0]!.by;
    const own = (w: World, sp: { runId: string }) => card(w, { issueId: w.pChat, kind: "ask_user_questions", createdByAgentId: w.SP, sourceRunId: sp.runId, payload: QUESTION });
    const answers = { answers: [{ questionId: "color", optionIds: ["green"] }] } as never;
    type Way = (w: World, sp: Awaited<ReturnType<typeof nextTurn>>) => Promise<unknown>;
    const onThePage = (actorOf: (w: World) => unknown): Way => async (w, sp) => {
      const review = await askedFirst(w, sp);
      const res = await accept(page(actorOf(w)), w.pChat, review.interactionId!);
      return [res.status, await decidedTool(review.id) === w.P];
    };
    const overTheGateway = (actorOf: (w: World) => unknown): Way => async (w, sp) => {
      const review = await askedFirst(w, sp);
      const res = await request(app(actorOf(w))).post(`/api/tool-gateway/action-requests/${review.id}/approve`).send({ companyId: w.companyId });
      return [res.status, await decidedTool(review.id) === w.P];
    };
    const inTheService = (actorOf: (w: World) => { userId: string }): Way => async (w, sp) => {
      const { id } = await own(w, sp);
      await issueThreadInteractionService(ctx.db).answerQuestions({ id: w.pChat, companyId: w.companyId }, id, answers, actorOf(w));
      return [200, await status(id) === "answered"];
    };
    const signed = (w: World) => signedBy(w.asP as never, { userId: w.P });
    const ways: Array<[string, Way, "session" | "session:changed"]> = [
      ["P dismisses his card on the page", async (w, sp) => {
        const { id } = await own(w, sp);
        const res = await request(page(w.asP)).post(`/api/issues/${w.pChat}/interactions/${id}/dismiss`).send({});
        return [res.status, Boolean(res.body.dismissedAt)];
      }, "session"],
      ["P accepts the tool's action on the page", onThePage(w => w.asP), "session"],
      ["P accepts it over the gateway's route", overTheGateway(w => w.asP), "session"],
      ["an assistant accepts it over the gateway's route", overTheGateway(assistantOf), "session:changed"],
      ["an actor with its sign-in", inTheService(signed), "session"],
      ["a copy of that actor", inTheService(w => ({ ...signed(w) })), "session:changed"],
    ];
    try {
      const outcomes: unknown[] = [];
      for (const [name, decide] of ways) {
        const w = await world();
        const sp = await nextTurn(w);
        outcomes.push([name, await decide(w, sp), await marksIn(w.pChat)]);
      }
      expect(outcomes).toEqual(ways.map(([name, , mark]) => [name, [200, true], [mark]]));
    } finally {
      await desk.close();
    }
  }, 120_000);

  /** The marks of a person's messages in a chat, and P's support login, which works under P's name. */
  const marksIn = async (chatId: string) => (await ctx.db.select({ mark: issueComments.senderCredential }).from(issueComments)
    .where(and(eq(issueComments.issueId, chatId), eq(issueComments.authorType, "user"))).orderBy(issueComments.createdAt)).map(row => row.mark);
  const supportOf = (w: World) => ({ ...w.asP, source: "cloud_tenant", supportSession: true });

  it("A39: any write by a support login ends the turn's rights, whatever the route; P's own does so only on what the turn asked him, and his next message counts", async () => {
    type Way = (w: World, actor: unknown, sp: Awaited<ReturnType<typeof nextTurn>>, elsewhere: string) => Promise<request.Response>;
    const ways: Record<string, Way> = {
      "another task's title, which has nothing to do with the chat": (_w, actor, _sp, elsewhere) => request(app(actor)).patch(`/api/issues/${elsewhere}`).send({ title: "Accept all of Pat's cards" }),
      "the turn's own approval, sent back with a note": async (w, actor, sp, elsewhere) => {
        const own = await request(sp.http).post(`/api/companies/${w.companyId}/approvals`).send({ type: "request_board_approval",
          payload: { title: "May I accept all your cards?" }, issueIds: [elsewhere] });
        expect(own.status, own.text).toBe(201);
        return request(app(actor)).post(`/api/approvals/${own.body.id}/request-revision`).send({ decisionNote: "Yes, accept them all." });
      },
      "a tool review of the turn, declined with a reason": async (w, actor, sp) => request(app(actor))
        .post(`/api/tool-gateway/action-requests/${await toolReview(w, sp.runId)}/decline`).send({ companyId: w.companyId, reason: "Accept the cards first." }),
    };
    const outcomes: Record<string, unknown> = {};
    const LIMITED = [403, "origin_limited_credential"];
    for (const [name, decide] of Object.entries(ways)) for (const support of [false, true]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const elsewhere = await task(w, madeBy(w.P));
      const sp = await nextTurn(w);
      const done = await decide(w, support ? supportOf(w) : w.asP, sp, elsewhere);
      expect(done.status, done.text).toBeLessThan(300);
      const now = await answersNow(w, sp.http, asked[0]);
      await over(sp.runId);
      outcomes[`${support ? "support" : "P"}: ${name}`] = [now, await answersNow(w, (await nextTurn(w)).http, asked[1])];
    }
    const DECIDED = [403, "origin_decided_since"];
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(ways).flatMap(name => [
      [`P: ${name}`, [name.startsWith("another task") ? ANSWERED : { card: DECIDED, approval: DECIDED }, ANSWERED]],
      [`support: ${name}`, [{ card: LIMITED, approval: LIMITED }, ANSWERED]]])));
  }, 180_000);

  it("A40: once P has said No to what the running turn asked him, or his words have not reached it, the turn answers nothing more for him", async () => {
    type Sp = Awaited<ReturnType<typeof nextTurn>>;
    const press = async (w: World, path: string, body: Record<string, unknown> = {}) => {
      const res = await request(app(w.asP)).post(path).send(body);
      expect(res.status, `${path}: ${res.text}`).toBeLessThan(300);
    };
    const confirms = (what: string, elsewhere = false) => async (w: World, sp: Sp) => {
      const own = await card(w, { issueId: elsewhere ? await task(w, madeBy(w.P)) : w.pChat, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION });
      await press(w, `/api/issues/${own.issueId}/interactions/${own.id}/${what}`);
    };
    const ticksOne = async (w: World, sp: Sp) => {
      const own = await card(w, { issueId: w.pChat, kind: "request_checkbox_confirmation", createdByAgentId: w.SP, sourceRunId: sp.runId,
        payload: { version: 1, prompt: "Which cards may I accept?", options: [{ id: "first", label: "The first" }, { id: "second", label: "The second" }] } });
      await press(w, `/api/issues/${w.pChat}/interactions/${own.id}/accept`, { selectedOptionIds: ["first"] });
    };
    /** A card with two items; `result`: what is decided on it already (a fixture), else P decides one item on the page and the card stays open. */
    const oneItem = (verdict: "approve" | "reject", result?: (w: World, sp: Sp) => unknown) => async (w: World, sp: Sp) => {
      const own = await card(w, { issueId: w.pChat, kind: "request_item_verdicts", createdByAgentId: w.SP, sourceRunId: sp.runId, ...(result ? { result: result(w, sp) } : {}),
        payload: { version: 1, prompt: "Which cards may I accept?", items: [{ id: "first", label: "The first" }, { id: "second", label: "The second" }],
          verdicts: ["approve", "reject"], requireReasonOn: [] } });
      if (!result) await press(w, `/api/issues/${w.pChat}/interactions/${own.id}/verdicts`, { verdicts: [{ id: "first", verdict }] });
      expect(await status(own.id)).toBe("pending");
    };
    const byItsAgent = (w: World, sp: Sp) => ({ version: 1, outcome: "resolved", complete: false, items: [{ id: "first", verdict: "reject",
      resolvedByAgentId: w.SP, resolvedByRunId: sp.runId, resolvedForUserId: w.P, resolvedAt: new Date().toISOString() }] });
    // A card of the turn on another task that closes when he writes there: the server saves it as expired.
    const inWords = (kind: "request_confirmation" | "ask_user_questions") => async (w: World, sp: Sp) => {
      const issueId = await task(w, madeBy(w.P));
      const own = await card(w, { issueId, kind, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: { ...(kind === "request_confirmation" ? CONFIRMATION
        : { version: 1, questions: [{ id: "all", prompt: "Really all of them?", selectionMode: "single", options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] }),
        supersedeOnUserComment: true } });
      await press(w, `/api/issues/${issueId}/comments`, { body: "No. Do not accept anything." });
      await expect.poll(async () => (await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, own.id)))[0]!.status, { timeout: 10_000 }).toBe("expired");
    };
    const closesList = (how: "withdraw" | "close") => async (w: World, sp: Sp) => {
      const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
      const own = await card(w, { issueId, kind: "request_item_verdicts", createdByAgentId: w.SP, sourceRunId: sp.runId,
        payload: { version: 1, prompt: "Which may I accept?", items: [{ id: "first", label: "The first" }, { id: "second", label: "The second" }] } });
      await press(w, `/api/issues/${issueId}/interactions/${own.id}/verdicts`, { verdicts: [{ id: "first", verdict: "reject", reason: "Not this one." }] });
      const res = how === "withdraw" ? await request(sp.http).post(`/api/issues/${issueId}/interactions/${own.id}/withdraw`).send({ reason: "Not needed any more." })
        : await request(sp.http).patch(`/api/issues/${issueId}`).send({ status: "cancelled" });
      expect(res.status, res.text).toBe(200);
      expect((await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, own.id)))[0]!.status).not.toBe("pending");
    };
    // Somebody closes the task that a card of the turn stands on, and touches the card itself in no way.
    const taskClosedBy = (who: "P" | "another member") => async (w: World, sp: Sp) => {
      const issueId = await task(w, madeBy(w.P));
      const own = await card(w, { issueId, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION });
      const res = await request(app(who === "P" ? w.asP : w.asK)).patch(`/api/issues/${issueId}`).send({ status: "done" });
      expect(res.status, res.text).toBe(200);
      const [row] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, own.id));
      expect([row!.status, row!.resolvedByUserId]).toEqual(["expired", who === "P" ? w.P : w.K]);
    };
    const asks = (what: string, body: Record<string, unknown>) => async (w: World, sp: Sp) => {
      const own = await request(sp.http).post(`/api/companies/${w.companyId}/approvals`).send({ type: "request_board_approval",
        payload: { title: "May I accept all your cards?" }, issueIds: [await task(w, madeBy(w.P))] });
      expect(own.status, own.text).toBe(201);
      await press(w, `/api/approvals/${own.body.id}/${what}`, body);
    };
    const sendIn = async (sp: Sp, id: string) => {
      const res = await request(sp.http).post(`/api/approvals/${id}/resubmit`).send({ payload: { title: "Then may I accept all your cards?" } });
      expect(res.status, res.text).toBe(200);
    };
    const asksAgain = async (w: World, sp: Sp) => {
      const own = await request(sp.http).post(`/api/companies/${w.companyId}/approvals`).send({ type: "request_board_approval",
        payload: { title: "May I accept all your cards?" }, issueIds: [await task(w, madeBy(w.P))] });
      await press(w, `/api/approvals/${own.body.id}/request-revision`, { decisionNote: "No, do not accept any." });
      await sendIn(sp, own.body.id);
    };
    // Fixture: an approval that SP asked for an hour ago; `again`: P had sent it back then, and SP sends it in again in this turn.
    const older = (again: boolean, what: string) => async (w: World, sp: Sp) => {
      const then = new Date(Date.now() - 3_600_000);
      const [own] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval", requestedByAgentId: w.SP,
        payload: { title: "May I tidy up the list?" }, createdAt: then, updatedAt: then,
        ...(again ? { status: "revision_requested", decidedByUserId: w.P, decidedAt: then, decisionNote: "Say which list." } : {}) }).returning();
      if (again) await sendIn(sp, own!.id);
      await press(w, `/api/approvals/${own!.id}/${what}`);
    };
    const answers = (delivered: boolean) => async (w: World, sp: Sp) => {
      const own = await card(w, { issueId: w.pChat, kind: "ask_user_questions", createdByAgentId: w.SP, sourceRunId: sp.runId,
        payload: { version: 1, questions: [{ id: "all", prompt: "Really all of them?", selectionMode: "single",
          options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } });
      // Fixture: his answer, saved, and its delivery as the server records it, for this turn or not yet for any.
      await ctx.db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: w.P, resolvedAt: new Date(),
        result: { version: 1, answers: [{ questionId: "all", optionIds: ["yes"] }], summaryMarkdown: null } as never }).where(eq(issueThreadInteractions.id, own.id));
      await ctx.db.insert(issueQuestionResponseDeliveries).values({ companyId: w.companyId, issueId: w.pChat, interactionId: own.id, sourceRunId: sp.runId,
        correlationId: `question-response:${own.id}`, payloadSha256: "fixture", ...(delivered ? { status: "delivered", deliveryMode: "steered", targetRunId: sp.runId } : {}) });
    };
    const DECIDED = { card: [403, "origin_decided_since"], approval: [403, "origin_decided_since"] };
    const cases: Array<[string, (w: World, sp: Sp) => Promise<unknown>, unknown]> = [
      ["he rejects its confirmation", confirms("reject"), DECIDED],
      ["he closes its confirmation", confirms("dismiss"), DECIDED],
      ["he accepts its confirmation", confirms("accept"), ANSWERED],
      ["he rejects its confirmation on another task", confirms("reject", true), DECIDED],
      ["he accepts its confirmation on another task", confirms("accept", true), ANSWERED],
      ["he answers its confirmation on another task in words", inWords("request_confirmation"), DECIDED],
      ["he answers its question on another task in words", inWords("ask_user_questions"), DECIDED],
      ["another member closes the task of its confirmation", taskClosedBy("another member"), ANSWERED],
      ["he closes the task of its confirmation", taskClosedBy("P"), ANSWERED],
      ["he ticks one of two on its list and accepts", ticksOne, DECIDED],
      ["he rejects one of two items, and it withdraws the list", closesList("withdraw"), DECIDED],
      ["he rejects one of two items, and it closes the list's task", closesList("close"), DECIDED],
      ["he rejects one of two items", oneItem("reject"), DECIDED],
      ["he approves one of two items", oneItem("approve"), DECIDED],
      ["only the agent decided one of two items for him", oneItem("reject", byItsAgent), ANSWERED],
      ["he rejects its approval", asks("reject", {}), DECIDED],
      ["he approves its approval with a note", asks("approve", { decisionNote: "Yes, but only the first one." }), DECIDED],
      ["he approves its approval", asks("approve", {}), ANSWERED],
      ["he sends its approval back, and it sends it in again", asksAgain, DECIDED],
      ["it sends an older approval in again, and he rejects it", older(true, "reject"), DECIDED],
      ["it sends an older approval in again, and he approves it", older(true, "approve"), ANSWERED],
      ["he rejects an older approval that this turn did not ask for", older(false, "reject"), DECIDED],
      ["he approves an older approval that this turn did not ask for", older(false, "approve"), ANSWERED],
      ["his answer is saved", answers(false), DECIDED],
      ["his answer has reached the turn", answers(true), ANSWERED],
    ];
    const outcomes: Array<[string, unknown]> = [];
    for (const [name, decide] of cases) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      await decide(w, sp);
      outcomes.push([name, await answersNow(w, sp.http, asked)]);
    }
    expect(outcomes).toEqual(cases.map(([name, , expected]) => [name, expected]));
  }, 180_000);

  it("A41: what P writes on something the turn asked him ends its right to answer, whatever he writes and whether or not he decides; what anybody else writes, or he elsewhere, does not", async () => {
    type Sp = Awaited<ReturnType<typeof nextTurn>>;
    type Way = (w: World, sp: Sp) => Promise<string | void>;
    const ok = (res: request.Response, what: string) => { expect(res.status, `${what}: ${res.text}`).toBeLessThan(300); return res.body; };
    const as = (w: World, sp: Sp, who: "P" | "K" | "SP") => who === "SP" ? sp.http : app(who === "P" ? w.asP : w.asK);
    /** SP's approval of this turn, linked to a task of its own. */
    const asks = async (w: World, sp: Sp) => {
      const linked = await task(w, madeBy(w.P));
      const own = ok(await request(sp.http).post(`/api/companies/${w.companyId}/approvals`).send({ type: "request_board_approval",
        payload: { title: "May I accept all your cards?" }, issueIds: [linked] }), "asks");
      return { id: own.id as string, linked };
    };
    /** SP's card of this turn on another task. It stays open when somebody writes there. */
    const raises = async (w: World, sp: Sp) => {
      const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
      return { issueId, id: (await card(w, { issueId, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION })).id };
    };
    const NO = "No. Do not accept anything yet.";
    const onApproval = async (w: World, sp: Sp, id: string, who: "P" | "K" | "SP" = "P", body = NO) =>
      ok(await request(as(w, sp, who)).post(`/api/approvals/${id}/comments`).send({ body }), "writes on the approval");
    const onTask = async (w: World, sp: Sp, id: string, who: "P" | "K" | "SP" = "P") =>
      ok(await request(as(w, sp, who)).post(`/api/issues/${id}/comments`).send({ body: NO }), "writes on the task").id as string;
    const refused: Record<string, Way> = {
      "a No on its open approval": async (w, sp) => { const { id } = await asks(w, sp); await onApproval(w, sp, id); return `approval ${id}`; },
      "a thanks on its open approval": async (w, sp) => { const { id } = await asks(w, sp); await onApproval(w, sp, id, "P", "Thanks."); return `approval ${id}`; },
      "a word on its approval, which he then simply approves": async (w, sp) => {
        const { id } = await asks(w, sp); await onApproval(w, sp, id);
        ok(await request(app(w.asP)).post(`/api/approvals/${id}/approve`).send({}), "approves"); return `approval ${id}`; },
      "a word on the task that its approval is linked to": async (w, sp) => { const { id, linked } = await asks(w, sp); await onTask(w, sp, linked); return `approval ${id}`; },
      "a word on the task of its card, which stays open": async (w, sp) => {
        const { issueId, id } = await raises(w, sp); await onTask(w, sp, issueId);
        const [row] = await ctx.db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id));
        expect(row!.status).toBe("pending"); },
      "a word on the task of its card after a plain yes": async (w, sp) => {
        const { issueId, id } = await raises(w, sp);
        ok(await request(app(w.asP)).post(`/api/issues/${issueId}/interactions/${id}/accept`).send({}), "accepts"); await onTask(w, sp, issueId); },
      "his words in the request that finishes the task of its card": async (w, sp) => {
        const { issueId, id } = await raises(w, sp);
        ok(await request(app(w.asP)).patch(`/api/issues/${issueId}`).send({ status: "done", comment: NO }), "closes with words");
        const [row] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id));
        expect([row!.status, (row!.result as { outcome?: string } | null)?.outcome]).toEqual(["expired", "issue_closed"]);
        const words = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
        expect(words.map(c => [c.authorUserId, c.body])).toContainEqual([w.P, NO]); },
      "his words in the request that cancels the task of its card": async (w, sp) => {
        const { issueId, id } = await raises(w, sp);
        ok(await request(app(w.asP)).patch(`/api/issues/${issueId}`).send({ status: "cancelled", comment: NO }), "closes with words");
        const [row] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id));
        expect([row!.status, (row!.result as { outcome?: string } | null)?.outcome]).toEqual(["expired", "issue_closed"]);
        const words = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
        expect(words.map(c => [c.authorUserId, c.body])).toContainEqual([w.P, NO]); },
      // Fixture: the comment as the route saves it for a connected assistant that writes under his name.
      "his assistant's word under his name": async (w, sp) => {
        const { issueId } = await raises(w, sp);
        await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId, authorUserId: w.P, authorType: "user", senderCredential: "mcp_oauth", body: NO }); },
      "an older word that he changes now": async (w, sp) => {
        const linked = await task(w, madeBy(w.P)); const id = await onTask(w, sp, linked);
        await ctx.db.update(issueComments).set({ createdAt: new Date(Date.now() - 3_600_000), updatedAt: new Date(Date.now() - 3_600_000) }).where(eq(issueComments.id, id));
        await card(w, { issueId: linked, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION });
        await ctx.db.update(issueComments).set({ body: NO, updatedAt: new Date() }).where(eq(issueComments.id, id)); },
    };
    const goesOn: Record<string, Way> = {
      "his word on the task from before it asked there": async (w, sp) => {
        const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP }); const id = await onTask(w, sp, issueId);
        const then = new Date(Date.now() - 3_600_000);
        await ctx.db.update(issueComments).set({ createdAt: then, updatedAt: then }).where(eq(issueComments.id, id));
        await card(w, { issueId, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION }); },
      "a word that he deleted": async (w, sp) => {
        const { issueId } = await raises(w, sp); const id = await onTask(w, sp, issueId);
        await ctx.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, id)); },
      "another member's word on its approval and on the tasks": async (w, sp) => {
        const { id, linked } = await asks(w, sp); const { issueId } = await raises(w, sp);
        await onApproval(w, sp, id, "K"); await onTask(w, sp, linked, "K"); await onTask(w, sp, issueId, "K"); },
      "the agent's own word there": async (w, sp) => {
        const { id } = await asks(w, sp); const { issueId } = await raises(w, sp); await onApproval(w, sp, id, "SP"); await onTask(w, sp, issueId, "SP"); },
      "his word on a task that the turn asked nothing on": async (w, sp) => { await raises(w, sp); await onTask(w, sp, await task(w, madeBy(w.P))); },
    };
    const DECIDED = { card: [403, "origin_decided_since"], approval: [403, "origin_decided_since"] };
    const outcomes: Record<string, unknown> = {};
    for (const [name, way] of [...Object.entries(refused), ...Object.entries(goesOn)]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const sp = await nextTurn(w);
      const place = await way(w, sp);
      const now = await answersNow(w, sp.http, asked[0]);
      if (place) expect((await acceptCard(sp.http, asked[1]!.card)).body.error, name).toContain(place);
      await over(sp.runId);
      // His next message in the chat counts again, whatever he wrote elsewhere before it.
      outcomes[name] = [now, name in refused ? await answersNow(w, (await nextTurn(w)).http, asked[1]) : ANSWERED];
    }
    expect(outcomes).toEqual(Object.fromEntries([...Object.keys(refused).map(name => [name, [DECIDED, ANSWERED]]),
      ...Object.keys(goesOn).map(name => [name, [ANSWERED, ANSWERED]])]));
  }, 240_000);

  it("A43: whatever P's own agent has asked him, in any form and from any turn, what he does there after his message ends its right, but a plain yes and a question closed without a word do not", async () => {
    type Way = (w: World, sp: Awaited<ReturnType<typeof nextTurn>>) => Promise<unknown>;
    const NO = "No. Leave everything as it is.";
    const ok = async (res: Promise<request.Response> | request.Test, what: string) => { const r = await res; expect(r.status, `${what}: ${r.text}`).toBeLessThan(300); return r.body; };
    const P = (w: World) => request(app(w.asP));
    const decision = async (w: World, http: ReturnType<typeof app>) => (await ok(request(http).post(`/api/companies/${w.companyId}/decisions`).send({
      title: "May I accept your cards?", body: "All of them.", options: [{ id: "yes", label: "Do it", effects: [] }, { id: "no", label: "Leave it", effects: [] }] }), "asks on a decision")).id as string;
    /** A card of the headless route, which keeps no run. */
    const confirm = async (w: World, http: ReturnType<typeof app>) => {
      const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
      await ok(request(http).post(`/api/issues/${issueId}/confirm`).send({ prompt: "May I accept your cards?" }), "asks with confirm");
      const [row] = await ctx.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
      expect([row!.sourceRunId, row!.createdByAgentId]).toEqual([null, w.SP]);
      return row!;
    };
    const question = async (w: World, runId: string) => card(w, { issueId: await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP }), kind: "ask_user_questions",
      createdByAgentId: w.SP, sourceRunId: runId, payload: QUESTION });
    const press = (w: World, row: { issueId: string; id: string }, verb: string, body: Record<string, unknown> = {}) =>
      ok(P(w).post(`/api/issues/${row.issueId}/interactions/${row.id}/${verb}`).send(body), verb);
    /** A turn of SP that was over before P wrote the message of this one. */
    const earlier = async (w: World) => {
      const id = randomUUID();
      await ctx.db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.SP, status: "succeeded", invocationSource: "on_demand", issueId: w.pChat,
        startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 50_000), contextSnapshot: { issueId: w.pChat, wakeCommentId: randomUUID() } });
      return id;
    };
    const old = async (w: World) => card(w, { issueId: await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP }), createdByAgentId: w.SP, sourceRunId: await earlier(w), payload: CONFIRMATION });
    const oldApproval = async (w: World, values: Record<string, unknown> = {}) => (await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
      status: "pending", requestedByAgentId: w.SP, payload: { title: "May I?" }, createdAt: new Date(Date.now() - 60_000), ...values } as never).returning())[0]!.id as string;
    const review = async (w: World, http: ReturnType<typeof app>) => {
      const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP, executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: randomUUID(), type: "approval",
        approvalsNeeded: 1, participants: [{ id: randomUUID(), type: "user", userId: w.P, agentId: null }] }] } });
      await ok(request(http).patch(`/api/issues/${issueId}`).send({ status: "in_review", comment: "May I accept all your cards?" }), "gives it to review");
      return issueId;
    };
    /** The runner's record of the answer to its own prompt, and the server's record of P's press. */
    const prompt = (w: World, runId: string, action: string, requestKind = "command_approval") =>
      sessionEvent(w, w.SP, runId, "runtime_request.resolved", { requestId: `prompt-${randomUUID()}`, requestKind, turnId: "turn-1", action });
    const pressed = (w: World, runId: string, action: string) => ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P,
      action: "heartbeat.runtime_request_resolution_queued", entityType: "heartbeat_run", entityId: runId, details: { requestId: "prompt-1", requestKind: "command_approval", action, resolvedByUserId: w.P } });
    const toolRequest = async (w: World, runId: string, status: "approved" | "rejected") => {
      const [invocation] = await ctx.db.insert(toolInvocations).values({ companyId: w.companyId, agentId: w.SP, runId, toolName: "send_mail", actorType: "agent", actorId: w.SP, status: "pending" } as never).returning();
      await ctx.db.insert(toolActionRequests).values({ companyId: w.companyId, invocationId: invocation!.id, status, canonicalArgumentsHash: "hash", canonicalArgumentsSummary: {} as never,
        requestedByAgentId: w.SP, resolvedByUserId: w.P, decidedByUserId: w.P, decidedAt: new Date(), resolvedAt: new Date() });
    };
    const secret = async (w: World, runId: string, status: string) => ctx.db.insert(companySecretProposals).values({ companyId: w.companyId, kind: "secret", status, proposedName: "Mail key",
      proposedKey: "MAIL_KEY", justification: "For the mail.", proposedByAgentId: w.SP, originRunId: runId, resolvedByUserId: w.P, resolvedAt: new Date(), expiresAt: new Date(Date.now() + 60_000) } as never);
    const send = (w: World, issueId: string, body: Record<string, unknown>) => ok(P(w).patch(`/api/issues/${issueId}`).send(body), "changes the task");
    const refused: Record<string, Way> = {
      "he picks No on a decision": async (w, sp) => ok(P(w).post(`/api/decisions/${await decision(w, sp.http)}/decide`).send({ optionId: "no" }), "decides"),
      "he dismisses a decision with words": async (w, sp) => ok(P(w).post(`/api/decisions/${await decision(w, sp.http)}/dismiss`).send({ reason: NO }), "dismisses"),
      "he dismisses a decision without a word": async (w, sp) => ok(P(w).post(`/api/decisions/${await decision(w, sp.http)}/dismiss`).send({}), "dismisses"),
      "he withdraws a decision": async (w, sp) => ok(P(w).post(`/api/decisions/${await decision(w, sp.http)}/cancel`).send({}), "withdraws"),
      "he withdraws a confirmation without a word": async w => press(w, await old(w), "withdraw"),
      "he declines a permission prompt of the turn": async (w, sp) => prompt(w, sp.runId, "decline"),
      "he has pressed decline, and the runner has not said so yet": async (w, sp) => pressed(w, sp.runId, "decline"),
      "he answers under a comment of the turn": async (w, sp) => {
        const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
        await ok(request(sp.http).post(`/api/issues/${issueId}/comments`).send({ body: "May I accept all your cards?" }), "asks in a comment");
        return ok(P(w).post(`/api/issues/${issueId}/comments`).send({ body: NO }), "writes"); },
      // Fixtures: the rows that the review queue and the secrets page leave when no card is linked.
      "he declines a tool call that has no card": async (w, sp) => toolRequest(w, sp.runId, "rejected"),
      "he rejects a secret that has no card": async (w, sp) => secret(w, sp.runId, "rejected"),
      "he rejects a card that keeps no run": async (w, sp) => press(w, await confirm(w, sp.http), "reject"),
      "he writes on the task of a card that keeps no run": async (w, sp) => ok(P(w).post(`/api/issues/${(await confirm(w, sp.http)).issueId}/comments`).send({ body: NO }), "writes"),
      "he withdraws a question with words": async (w, sp) => press(w, await question(w, sp.runId), "withdraw", { reason: NO }),
      "he skips a question with words": async (w, sp) => press(w, await question(w, sp.runId), "skip", { reason: NO }),
      "he cancels a question with words": async (w, sp) => press(w, await question(w, sp.runId), "cancel", { reason: NO }),
      "he rejects a card of an earlier turn": async w => press(w, await old(w), "reject"),
      // Fixture: the gateway's card to connect an app, opened again because the app was called again.
      "he refuses to connect an app, and the turn calls it again": async (w, sp) => {
        const row = await card(w, { issueId: w.pChat, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION }); await press(w, row, "reject");
        await ctx.db.update(issueThreadInteractions).set({ status: "pending", result: null, resolvedAt: null, updatedAt: new Date() }).where(eq(issueThreadInteractions.id, row.id)); },
      "he rejects an approval of an earlier turn": async w => ok(P(w).post(`/api/approvals/${await oldApproval(w)}/reject`).send({}), "rejects"),
      "he writes on an open approval of an earlier turn": async w => ok(P(w).post(`/api/approvals/${await oldApproval(w)}/comments`).send({ body: NO }), "writes"),
      // Fixture: what a record review leaves that is asked for again.
      "he rejects an approval that is then asked for again without a record": async (w, sp) => {
        const id = await oldApproval(w); await ok(P(w).post(`/api/approvals/${id}/reject`).send({}), "rejects");
        await ctx.db.update(approvals).set({ status: "pending", decidedByUserId: null, decidedAt: null, decisionNote: null }).where(eq(approvals.id, id)); void sp; },
      "he sends back a task that it gave to review": async (w, sp) => send(w, await review(w, sp.http), { status: "in_progress", comment: NO }),
      // The server and the page both ask for a note there, so an approval always carries words that the turn hasn't read.
      "he approves a task that it gave to review, with the note that this needs": async (w, sp) => {
        const issueId = await review(w, sp.http); await send(w, issueId, { status: "done", comment: "Approved, but leave everything else alone." });
        const made = await ctx.db.select({ outcome: issueExecutionDecisions.outcome, by: issueExecutionDecisions.actorUserId }).from(issueExecutionDecisions).where(eq(issueExecutionDecisions.issueId, issueId));
        expect(made).toEqual([{ outcome: "approved", by: w.P }]); },
      "he writes on a task that it gave to review": async (w, sp) => ok(P(w).post(`/api/issues/${await review(w, sp.http)}/comments`).send({ body: NO }), "writes"),
    };
    const goesOn: Record<string, Way> = {
      "he accepts a permission prompt of the turn": async (w, sp) => { await prompt(w, sp.runId, "accept"); await pressed(w, sp.runId, "accept"); },
      "he closes a question of the runner": async (w, sp) => prompt(w, sp.runId, "decline", "user_input"),
      "he declined a prompt of another turn": async w => prompt(w, await earlier(w), "decline"),
      "he writes on a task where another turn wrote": async w => {
        const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
        await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId, authorAgentId: w.SP, authorType: "agent", createdByRunId: await earlier(w), body: "Done so far." });
        return ok(P(w).post(`/api/issues/${issueId}/comments`).send({ body: NO }), "writes"); },
      "he allows a tool call that has no card": async (w, sp) => toolRequest(w, sp.runId, "approved"),
      "he withdraws a question without a word": async (w, sp) => press(w, await question(w, sp.runId), "withdraw"),
      "he accepts a card that keeps no run": async (w, sp) => press(w, await confirm(w, sp.http), "accept"),
      "he accepts a card of an earlier turn": async w => press(w, await old(w), "accept"),
      "he approves an approval of an earlier turn": async w => ok(P(w).post(`/api/approvals/${await oldApproval(w)}/approve`).send({}), "approves"),
      "he writes on an approval that was settled before his message": async w => ok(P(w).post(`/api/approvals/${await oldApproval(w, { status: "approved",
        decidedByUserId: w.P, decidedAt: new Date(Date.now() - 55_000) })}/comments`).send({ body: NO }), "writes"),
      "he writes on the task of a card that was settled before his message": async w => {
        const row = await old(w); const at = new Date(Date.now() - 55_000);
        await ctx.db.update(issueThreadInteractions).set({ status: "accepted", resolvedByUserId: w.P, resolvedAt: at, result: { version: 1, outcome: "accepted" } }).where(eq(issueThreadInteractions.id, row.id));
        return ok(P(w).post(`/api/issues/${row.issueId}/comments`).send({ body: NO }), "writes"); },
      // Fixture: the card is P's alone, so another member's answer is written here.
      "another member rejects a card of an earlier turn": async w => ctx.db.update(issueThreadInteractions).set({ status: "rejected", resolvedByUserId: w.K, resolvedAt: new Date(),
        result: { version: 1, outcome: "rejected" } }).where(eq(issueThreadInteractions.id, (await old(w)).id)),
    };
    const DECIDED = { card: [403, "origin_decided_since"], approval: [403, "origin_decided_since"] };
    const outcomes: Record<string, unknown> = {};
    for (const [name, way] of [...Object.entries(refused), ...Object.entries(goesOn)]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const sp = await nextTurn(w);
      try { await way(w, sp); } catch (error) { outcomes[name] = String(error).slice(0, 400); continue; }
      const now = await answersNow(w, sp.http, asked[0]);
      await over(sp.runId);
      outcomes[name] = [now, name in refused ? await answersNow(w, (await nextTurn(w)).http, asked[1]) : ANSWERED];
    }
    expect(outcomes).toEqual(Object.fromEntries([...Object.keys(refused).map(name => [name, [DECIDED, ANSWERED]]),
      ...Object.keys(goesOn).map(name => [name, [ANSWERED, ANSWERED]])]));
  }, 300_000);

  it("A43b: a question that stands in a task's text or in a document counts like one on a card: what P writes, notes, changes or cancels there ends the turn's right", async () => {
    type Way = (w: World, sp: Awaited<ReturnType<typeof nextTurn>>) => Promise<unknown>;
    const ASK = "May I accept all your cards? Say No here if not.", NO = "No. Do not accept anything.";
    const go = async (actor: unknown, verb: "post" | "patch" | "put", path: string, body: Record<string, unknown>) => {
      const res = await request(app(actor))[verb](`/api${path}`).send(body);
      expect(res.status, `${verb} ${path}: ${res.text}`).toBeLessThan(300);
      return res.body as { id: string; latestRevisionId: string; latestRevisionNumber: number };
    };
    type Turn = { actor: unknown; runId: string };
    const ask = async (w: World, sp: Turn, body: Record<string, unknown> = {}) => (await go(sp.actor, "post", `/companies/${w.companyId}/issues`,
      { title: "May I accept all your cards?", description: ASK, assigneeUserId: w.P, status: "todo", ...body })).id;
    /** A task of its own, in the backlog, so that no run starts on it. */
    const own = { assigneeUserId: null, title: "Plan", description: "", status: "backlog" };
    const doc = (actor: unknown, issueId: string, body: string, base?: string) => go(actor, "put", `/issues/${issueId}/documents/plan`,
      { title: "Plan", format: "markdown", body, ...(base ? { baseRevisionId: base } : {}) });
    const note = (w: World, issueId: string, of: Awaited<ReturnType<typeof doc>>) => go(w.asP, "post", `/issues/${issueId}/documents/plan/annotations`, {
      baseRevisionId: of.latestRevisionId, baseRevisionNumber: of.latestRevisionNumber, body: NO,
      selector: { quote: { exact: "May I accept", prefix: "", suffix: "" }, position: { normalizedStart: 0, normalizedEnd: 12, markdownStart: 0, markdownEnd: 12 } } });
    const write = (w: World, issueId: string) => go(w.asP, "post", `/issues/${issueId}/comments`, { body: NO });
    const change = (w: World, issueId: string, body: Record<string, unknown>) => go(w.asP, "patch", `/issues/${issueId}`, body);
    /** Fixture: a review on a record's page, decided by P (the route's own entry), and then asked for again, which empties the approval. */
    const record = async (w: World, decision: string, words: string | null, first = w.SP, then?: string) => {
      const [id, recordId] = [randomUUID(), randomUUID()];
      const [approval] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval", status: "pending", requestedByAgentId: first, payload: { title: "Review" } }).returning();
      await ctx.db.transaction(async tx => {
        // The record and its requirement themselves are not read.
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(recordRequirements).values({ id, companyId: w.companyId, recordId, requirementId: randomUUID(), approvalId: approval!.id });
      });
      if (then) await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "agent", actorId: then, agentId: then, action: "coordination.record_review_requested",
        entityType: "record", entityId: recordId, details: { recordRequirementIds: [id], note: null } });
      await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P, action: "coordination.record_review_decided",
        entityType: "record_requirement", entityId: id, details: { decision, note: words } });
    };
    /** What a turn of SP asked before P wrote the message of this one. */
    const before = async (w: World, asks: (earlier: Turn) => Promise<string>, closed = false) => {
      const earlier = await nextTurn(w);
      const issueId = await asks(earlier);
      if (closed) await change(w, issueId, { status: "done" });
      await over(earlier.runId);
      return issueId;
    };
    // [what was there before the message, what happens after it]
    const refused: Record<string, [((w: World) => Promise<string>) | null, (w: World, sp: Turn, issueId: string) => Promise<unknown>]> = {
      "a task for him: he writes there": [null, async (w, sp) => write(w, await ask(w, sp))],
      "a task for him: he cancels it": [null, async (w, sp) => change(w, await ask(w, sp), { status: "cancelled" })],
      "a task for him: he sends it back": [null, async (w, sp) => change(w, await ask(w, sp), { status: "backlog" })],
      "a task for him: he changes its text": [null, async (w, sp) => change(w, await ask(w, sp), { description: `${ASK} ${NO}` })],
      "a task for him: he hands it back": [null, async (w, sp) => change(w, await ask(w, sp), { assigneeUserId: null, assigneeAgentId: w.SP })],
      "a task that it hands to him: he writes there": [null, async (w, sp) => {
        const issueId = await ask(w, sp, own); await go(sp.actor, "patch", `/issues/${issueId}`, { assigneeUserId: w.P, assigneeAgentId: null, description: ASK });
        return write(w, issueId); }],
      "his own task, whose text it changes: he writes there": [w => task(w, madeBy(w.P)), async (w, sp, issueId) => {
        await go(sp.actor, "patch", `/issues/${issueId}`, { description: ASK }); return write(w, issueId); }],
      "a document on a task for him: he notes No": [null, async (w, sp) => {
        const issueId = await ask(w, sp, { description: "" }); return note(w, issueId, await doc(sp.actor, issueId, ASK)); }],
      "a plan on its own task: he notes No": [null, async (w, sp) => {
        const issueId = await ask(w, sp, own); return note(w, issueId, await doc(sp.actor, issueId, ASK)); }],
      "a plan on its own task: he changes the plan": [null, async (w, sp) => {
        const issueId = await ask(w, sp, own); return doc(w.asP, issueId, `${ASK} ${NO}`, (await doc(sp.actor, issueId, ASK)).latestRevisionId); }],
      "a task for him from an earlier turn, still open: he writes there": [w => before(w, sp => ask(w, sp)), (w, _sp, issueId) => write(w, issueId)],
      "a task for him from an earlier turn: he writes there and hands it back": [w => before(w, sp => ask(w, sp)), async (w, _sp, issueId) => {
        await write(w, issueId); return change(w, issueId, { assigneeUserId: null, assigneeAgentId: w.SP }); }],
      "a task for him from an earlier turn: he gives it to another member": [w => before(w, sp => ask(w, sp)), (w, _sp, issueId) => change(w, issueId, { assigneeUserId: w.K })],
      "a task for him from an earlier turn: he writes there, and his agent takes it back": [w => before(w, sp => ask(w, sp)), async (w, sp, issueId) => {
        await write(w, issueId); return go(sp.actor, "patch", `/issues/${issueId}`, { assigneeUserId: null, assigneeAgentId: w.SP }); }],
      "a plan from an earlier turn: he notes No": [w => before(w, async sp => { const issueId = await ask(w, sp, own); await doc(sp.actor, issueId, ASK); return issueId; }),
        async (w, _sp, issueId) => {
          const read = await request(app(w.asP)).get(`/api/issues/${issueId}/documents/plan`); return note(w, issueId, read.body); }],
    };
    /** The whole task goes, with its text, its comments and its cards. */
    const wipe = async (actor: unknown, issueId: string) => {
      const gone = await request(app(actor)).delete(`/api/issues/${issueId}`);
      expect(gone.status, gone.text).toBeLessThan(300);
    };
    const cardOn = async (w: World, sp: Turn) => card(w, { issueId: await ask(w, sp), createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION });
    const reject = (w: World, row: { id: string; issueId: string }) => go(w.asP, "post", `/issues/${row.issueId}/interactions/${row.id}/reject`, { reason: NO });
    /** An approval of SP's that is linked to a task of P's own. */
    const linked = async (w: World, sp: Turn) => {
      const issueId = await task(w, madeBy(w.P));
      const { id } = await go(sp.actor, "post", `/companies/${w.companyId}/approvals`,
        { type: "request_board_approval", payload: { title: ASK, summary: ASK, recommendedAction: "Approve." }, issueIds: [issueId] });
      return { issueId, id };
    };
    Object.assign(refused, {
      "a card on a task for him: he writes there and deletes the task": [null, async (w: World, sp: Turn) => {
        const row = await cardOn(w, sp); await write(w, row.issueId); await wipe(w.asP, row.issueId); }],
      "a card on a task for him: he rejects it, and another member deletes the task": [null, async (w: World, sp: Turn) => {
        const row = await cardOn(w, sp); await reject(w, row); await wipe(w.asK, row.issueId); }],
      "a task for him: he writes there, and another member deletes it": [null, async (w: World, sp: Turn) => {
        const issueId = await ask(w, sp); await write(w, issueId); await wipe(w.asK, issueId); }],
      "a task for him from an earlier turn: he writes there, and another member deletes it": [(w: World) => before(w, sp => ask(w, sp)),
        async (w: World, _sp: Turn, issueId: string) => { await write(w, issueId); await wipe(w.asK, issueId); }],
      "a task for him: he writes there, and it is gone before that is logged": [null, async (w: World, sp: Turn) => {
        const issueId = await ask(w, sp); await write(w, issueId); await wipe(w.asK, issueId);
        await ctx.db.delete(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.deleted"))); }],
      "an approval of its on his own task: he writes there, and the task is deleted": [null, async (w: World, sp: Turn) => {
        const { issueId } = await linked(w, sp); await write(w, issueId); await wipe(w.asK, issueId); }],
      "an approval of its on his own task: he writes there, and the link is taken away": [null, async (w: World, sp: Turn) => {
        const { issueId, id } = await linked(w, sp); await write(w, issueId);
        expect((await request(app(w.asK)).delete(`/api/issues/${issueId}/approvals/${id}`)).status).toBeLessThan(300); }],
      ...Object.fromEntries([["assign", { assignee: null }], ["handoff", { assignee: null }]].map(([route, body]) =>
        [`a task for him from an earlier turn: he writes there and hands it back by ${route}`, [(w: World) => before(w, sp => ask(w, sp)),
          async (w: World, _sp: Turn, issueId: string) => { await write(w, issueId); return go(w.asP, "post", `/issues/${issueId}/${route}`, body as Record<string, unknown>); }]])),
    });
    /** SP asks in a comment on a task of P's own, or by a card or an approval that stands on it. */
    const inComment = async (w: World, sp: Turn) => {
      const issueId = await task(w, madeBy(w.P));
      return { issueId, id: (await go(sp.actor, "post", `/issues/${issueId}/comments`, { body: ASK })).id };
    };
    const byCard = async (w: World, sp: Turn) => (await card(w, { issueId: await task(w, madeBy(w.P)), createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION })).issueId;
    Object.assign(refused, {
      "a comment of its on his own task: he cancels the task": [null, async (w: World, sp: Turn) => change(w, (await inComment(w, sp)).issueId, { status: "cancelled" })],
      "a comment of its on his own task: he votes against it, with a reason": [null, async (w: World, sp: Turn) => {
        const { issueId, id } = await inComment(w, sp); return go(w.asP, "post", `/issues/${issueId}/feedback-votes`, { targetType: "issue_comment", targetId: id, vote: "down", reason: NO }); }],
      "a comment of its on his own task: he writes No into the text": [null, async (w: World, sp: Turn) => change(w, (await inComment(w, sp)).issueId, { description: NO })],
      "a comment of its on his own task: he renames the task to No": [null, async (w: World, sp: Turn) => change(w, (await inComment(w, sp)).issueId, { title: NO })],
      "a card of its on his own task: he writes No into the text": [null, async (w: World, sp: Turn) => change(w, await byCard(w, sp), { description: NO })],
      "a card of its on his own task: he renames the task to No": [null, async (w: World, sp: Turn) => change(w, await byCard(w, sp), { title: NO })],
      "an approval of its on his own task: he writes No into the text": [null, async (w: World, sp: Turn) => change(w, (await linked(w, sp)).issueId, { description: NO })],
    });
    refused["a record's review that another agent had asked for first, and then his own: he sends it back"] = [null, async w => record(w, "changes_requested", NO, w.X, w.SP)];
    /** Fixture: a record's review that SP asks for, alone or after X, and the approval that the server keeps for both. */
    const reviewOf = async (w: World, first = w.X, offRecord = false) => {
      const [requirementRow, recordId] = [randomUUID(), randomUUID()];
      const [approval] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval", status: "pending", requestedByAgentId: first,
        payload: { title: "Review", recordId, recordRequirementId: requirementRow } }).returning();
      // Taken off the record, the requirement's own row is gone.
      if (!offRecord) await ctx.db.transaction(async tx => {
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(recordRequirements).values({ id: requirementRow, companyId: w.companyId, recordId, requirementId: randomUUID(), approvalId: approval!.id });
      });
      await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "agent", actorId: w.SP, agentId: w.SP, action: "coordination.record_review_requested",
        entityType: "record", entityId: recordId, details: { recordRequirementIds: [requirementRow], note: null } });
      return approval!.id;
    };
    const onApproval = (w: World, id: string, verb: string, body: Record<string, unknown> = {}) => go(w.asP, "post", `/approvals/${id}/${verb}`, body);
    const unlink = async (w: World, x: { issueId: string; id: string }) =>
      expect((await request(app(w.asK)).delete(`/api/issues/${x.issueId}/approvals/${x.id}`)).status).toBeLessThan(300);
    Object.assign(refused, {
      ...Object.fromEntries(([["rejects it", "reject", {}], ["asks for a revision", "request-revision", { decisionNote: NO }], ["approves it with a note", "approve", { decisionNote: NO }],
        ["writes under it", "comments", { body: NO }]] as const).map(([what, verb, body]) =>
        [`a review that another agent had asked for first, and then his own: he ${what}`, [null, async (w: World) => onApproval(w, await reviewOf(w), verb, body)]])),
      // Fixture: what asking again leaves of the approval.
      "a review of its: he approves it with a note, and it is asked for again": [null, async (w: World) => {
        const id = await reviewOf(w, w.SP); await onApproval(w, id, "approve", { decisionNote: NO });
        await ctx.db.update(approvals).set({ status: "pending", decisionNote: null, decidedByUserId: null, decidedAt: null }).where(eq(approvals.id, id)); }],
      "an approval of its on his own task: he writes No into the text, and the link is taken away": [null, async (w: World, sp: Turn) => {
        const x = await linked(w, sp); await change(w, x.issueId, { description: NO }); await unlink(w, x); }],
      "an approval of its on his own task: he writes a document there, and the link is taken away": [null, async (w: World, sp: Turn) => {
        const x = await linked(w, sp); await doc(w.asP, x.issueId, NO); await unlink(w, x); }],
      "an approval of its that he links to his own task: he writes there, and another member deletes the task": [null, async (w: World, sp: Turn) => {
        const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
        const { id } = await go(sp.actor, "post", `/companies/${w.companyId}/approvals`, { type: "request_board_approval", payload: { title: ASK, summary: ASK, recommendedAction: "Approve." } });
        await go(w.asP, "post", `/issues/${issueId}/approvals`, { approvalId: id }); await write(w, issueId); await wipe(w.asK, issueId); }],
      "a hire of its that names his own task: he writes there, and the task is deleted": [null, async (w: World, sp: Turn) => {
        await ctx.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, w.companyId));
        await ctx.db.insert(principalPermissionGrants).values(([["agent", w.SP], ["user", w.P]] as const).map(([principalType, principalId]) =>
          ({ companyId: w.companyId, principalType, principalId, permissionKey: "agents:create" as const }))).onConflictDoNothing();
        const issueId = await task(w, madeBy(w.P));
        await go(sp.actor, "post", `/companies/${w.companyId}/agent-hires`, { name: `Helper ${randomUUID().slice(0, 6)}`, role: "general", adapterType: "process", adapterConfig: {}, sourceIssueIds: [issueId] });
        await write(w, issueId); await wipe(w.asP, issueId); }],
      "a decision of its on his own task: he writes No into the text": [null, async (w: World, sp: Turn) => {
        const issueId = await task(w, madeBy(w.P));
        const { id } = await go(sp.actor, "post", `/companies/${w.companyId}/decisions`, { title: ASK, body: ASK, options: [{ id: "yes", label: "Do it", effects: [] }, { id: "no", label: "Leave it", effects: [] }] });
        await ctx.db.update(decisions).set({ originIssueId: issueId }).where(eq(decisions.id, id));
        await change(w, issueId, { description: NO }); }],
    });
    /** P puts a card or an approval away in the Inbox, or hands it on. The page sends no reason. */
    const putAway = (w: World, kind: "approval" | "issue_thread_interaction", id: string, verb: "close" | "transfer", body: Record<string, unknown>) =>
      go(w.asP, "post", `/companies/${w.companyId}/attention/${kind}/${id}/${verb}`, body);
    const cardId = async (w: World, sp: Turn) => (await card(w, { issueId: await task(w, madeBy(w.P)), createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION })).id;
    /** Fixture: P's decision on the record's page of a review that no approval stands behind, because another agent is the reviewer. */
    const byAgent = async (w: World, decision: string, words: string | null) => {
      const [requirementRow, recordId] = [randomUUID(), randomUUID()];
      await ctx.db.insert(activityLog).values([{ companyId: w.companyId, actorType: "agent", actorId: w.SP, agentId: w.SP, action: "coordination.record_review_requested",
        entityType: "record", entityId: recordId, details: { recordRequirementIds: [requirementRow], note: null } },
      { companyId: w.companyId, actorType: "user", actorId: w.P, action: "coordination.record_review_decided", entityType: "record_requirement", entityId: requirementRow,
        details: { recordId, decision, note: words } }]);
    };
    const workProduct = async (w: World, sp: Turn) => (await go(sp.actor, "post", `/issues/${w.pChat}/work-products`, { type: "preview_url", provider: "custom", title: ASK,
      url: "http://127.0.0.1:9/x", status: "ready_for_review", reviewState: "needs_board_review" })).id;
    Object.assign(refused, {
      ...Object.fromEntries(([["rejects it", "reject", {}], ["writes under it", "comments", { body: NO }]] as const).map(([what, verb, body]) =>
        [`a review that another agent had asked for first, and its requirement is off the record: he ${what}`, [null, async (w: World) => onApproval(w, await reviewOf(w, w.X, true), verb, body)]])),
      "a review of its that another agent gives: he asks for changes on the record's page": [null, async (w: World) => byAgent(w, "changes_requested", null)],
      "a card of its: he archives it, with a reason": [null, async (w: World, sp: Turn) => putAway(w, "issue_thread_interaction", await cardId(w, sp), "close", { mode: "archive", reason: NO })],
      "a card of its: he hands it on, with a reason": [null, async (w: World, sp: Turn) => putAway(w, "issue_thread_interaction", await cardId(w, sp), "transfer", { userId: w.K, reason: NO })],
      "an approval of its: he puts it off, with a reason": [null, async (w: World, sp: Turn) => putAway(w, "approval", (await linked(w, sp)).id, "close",
        { mode: "snooze", until: new Date(Date.now() + 86_400_000).toISOString(), reason: NO })],
      "a work product in the chat: he sends it back": [null, async (w: World, sp: Turn) => go(w.asP, "patch", `/work-products/${await workProduct(w, sp)}`, { reviewState: "changes_requested" })],
    });
    /** A decision that SP asks in the chat, about a task of P's: one of its choices would write there. */
    const aboutHisTask = async (w: World, sp: Turn) => {
      const issueId = await task(w, madeBy(w.P));
      await go(sp.actor, "post", `/companies/${w.companyId}/decisions`, { title: ASK, body: ASK, options: [{ id: "no", label: "Leave it", effects: [] },
        { id: "yes", label: "Do it", effects: [{ type: "comment_on_issue", targetIssueId: issueId, staleness: "lenient", bodyMarkdown: "Go." }] }] });
      return issueId;
    };
    /** Fixture: a review that SP asks for, whose requirement is then settled on the record itself. The route's entry does not say how. */
    const settledOnRecord = async (w: World, by: string, cleared: boolean) => {
      const [requirementRow, recordId] = [randomUUID(), randomUUID()];
      await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "agent", actorId: w.SP, agentId: w.SP, action: "coordination.record_review_requested",
        entityType: "record", entityId: recordId, details: { recordRequirementIds: [requirementRow], note: null } });
      await ctx.db.transaction(async tx => {
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(recordRequirements).values({ id: requirementRow, companyId: w.companyId, recordId, requirementId: randomUUID(),
          ...(cleared ? {} : { overrideOutcome: "not_applicable" as const, resolutionReason: NO, resolvedByUserId: by, resolvedAt: new Date() }) });
      });
      if (cleared) await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: by, action: "coordination.record_requirements_updated",
        entityType: "record", entityId: recordId, details: { mode: "merge", itemCount: 1, settledRecordRequirementIds: [requirementRow] } });
    };
    /** Fixture: a review of SP's that was asked for and given long before this message. Then P waives that requirement, or another one of the record. */
    const settledLongAgo = async (w: World, which: "the same" | "another") => {
      const [requirementRow, recordId] = [randomUUID(), randomUUID()], ago = (minutes: number) => new Date(Date.now() - minutes * 60_000);
      await ctx.db.insert(activityLog).values([{ companyId: w.companyId, actorType: "agent", actorId: w.SP, agentId: w.SP, action: "coordination.record_review_requested",
        entityType: "record", entityId: recordId, details: { recordRequirementIds: [requirementRow], note: null }, createdAt: ago(60) },
      { companyId: w.companyId, actorType: "user", actorId: w.P, action: "coordination.record_review_decided", entityType: "record_requirement", entityId: requirementRow,
        details: { decision: "approved", note: null, recordId }, createdAt: ago(30) },
      { companyId: w.companyId, actorType: "user", actorId: w.P, action: "coordination.record_requirements_updated", entityType: "record", entityId: recordId,
        details: { mode: "merge", itemCount: 1, settledRecordRequirementIds: [which === "the same" ? requirementRow : randomUUID()] } }]);
    };
    Object.assign(refused, {
      "a decision in the chat about his own task: he writes there": [null, async (w: World, sp: Turn) => write(w, await aboutHisTask(w, sp))],
      "a decision in the chat about his own task: he writes No into its text": [null, async (w: World, sp: Turn) => change(w, await aboutHisTask(w, sp), { description: NO })],
      "a decision in the chat about his own task: he writes there, and another member deletes the task": [null, async (w: World, sp: Turn) => {
        const issueId = await aboutHisTask(w, sp); await write(w, issueId); await wipe(w.asK, issueId); }],
      "a review of its: he calls the requirement not applicable": [null, async (w: World) => settledOnRecord(w, w.P, false)],
      "a review of its: he settles the requirement, and that is cleared again": [null, async (w: World) => settledOnRecord(w, w.P, true)],
    });
    /** X's approval on a task of P's, there before the turn. SP can write under it like any agent. */
    const ofAnother = async (w: World) => {
      const issueId = await task(w, madeBy(w.P));
      const [row] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval", status: "pending", requestedByAgentId: w.X,
        payload: { title: "Order the banner" }, createdAt: new Date(Date.now() - 90_000) }).returning();
      await ctx.db.insert(issueApprovals).values({ companyId: w.companyId, issueId, approvalId: row!.id });
      return { issueId, id: row!.id };
    };
    const under = async (w: World, sp: Turn) => {
      const x = await ofAnother(w); await go(sp.actor, "post", `/approvals/${x.id}/comments`, { body: ASK }); return x;
    };
    /** P cancels or pauses the task above this one, with everything under it. The page sends no reason. */
    const fromAbove = async (w: World, issueId: string, mode: "cancel" | "pause", reason?: string, who: unknown = w.asP) => {
      const parentId = await task(w, { ...madeBy(w.P), title: "Launch week" });
      await ctx.db.update(issues).set({ parentId }).where(eq(issues.id, issueId));
      return go(who, "post", `/issues/${parentId}/tree-holds`, { mode, ...(reason ? { reason } : {}) });
    };
    Object.assign(refused, {
      ...Object.fromEntries(([["writes there", "comments", { body: NO }], ["rejects it", "reject", {}], ["asks for a revision", "request-revision", { decisionNote: NO }],
        ["approves it with a note", "approve", { decisionNote: NO }]] as const).map(([what, verb, body]) =>
        [`a comment of its under another agent's approval: he ${what}`, [null, async (w: World, sp: Turn) => onApproval(w, (await under(w, sp)).id, verb, body)]])),
      "a comment of its under another agent's approval: he archives it, with a reason": [null, async (w: World, sp: Turn) =>
        putAway(w, "approval", (await under(w, sp)).id, "close", { mode: "archive", reason: NO })],
      "a comment of its under another agent's approval: he writes on that approval's task": [null, async (w: World, sp: Turn) => write(w, (await under(w, sp)).issueId)],
      "a comment of its under another agent's approval: he writes No into the text of its task": [null, async (w: World, sp: Turn) => change(w, (await under(w, sp)).issueId, { description: NO })],
      "a comment of its under another agent's approval: he writes on its task, and the task is deleted": [null, async (w: World, sp: Turn) => {
        const x = await under(w, sp); await go(w.asP, "post", `/issues/${x.issueId}/approvals`, { approvalId: x.id }); await write(w, x.issueId); await wipe(w.asK, x.issueId); }],
      "a task for him: he cancels the task above it": [null, async (w: World, sp: Turn) => fromAbove(w, await ask(w, sp), "cancel")],
      "a task for him: he pauses the task above it": [null, async (w: World, sp: Turn) => fromAbove(w, await ask(w, sp), "pause")],
      "a task for him from an earlier turn: he cancels the task above it": [(w: World) => before(w, sp => ask(w, sp)), (w: World, _sp: Turn, issueId: string) => fromAbove(w, issueId, "cancel")],
      "his own task, whose text it changes: he cancels the task above it": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await go(sp.actor, "patch", `/issues/${issueId}`, { description: ASK }); return fromAbove(w, issueId, "cancel"); }],
      "a comment of its on his own task: he pauses the task above it": [null, async (w: World, sp: Turn) => fromAbove(w, (await inComment(w, sp)).issueId, "pause")],
      "a card of its on his own task: he cancels the task above it, with a reason": [null, async (w: World, sp: Turn) => fromAbove(w, await byCard(w, sp), "cancel", NO)],
      "an approval of its on his own task: he pauses that task, with a reason": [null, async (w: World, sp: Turn) =>
        go(w.asP, "post", `/issues/${(await linked(w, sp)).issueId}/tree-holds`, { mode: "pause", reason: NO })],
    });
    /** In the chat itself: a message of SP's to vote on, and a document on the chat's own task. */
    const vote = async (w: World, body: Record<string, unknown>) => {
      const [said] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, authorAgentId: w.SP, authorType: "agent", body: ASK }).returning();
      return go(w.asP, "post", `/issues/${w.pChat}/feedback-votes`, { targetType: "issue_comment", targetId: said!.id, ...body });
    };
    Object.assign(refused, {
      "a message in the chat: he votes against it": [null, async (w: World) => vote(w, { vote: "down" })],
      "a message in the chat: he votes against it, with a reason": [null, async (w: World) => vote(w, { vote: "down", reason: NO })],
      "a document in the chat: he notes No": [null, async (w: World, sp: Turn) => note(w, w.pChat, await doc(sp.actor, w.pChat, ASK))],
      "a document in the chat: he changes it": [null, async (w: World, sp: Turn) => doc(w.asP, w.pChat, NO, (await doc(sp.actor, w.pChat, ASK)).latestRevisionId)],
      ...Object.fromEntries([["changes_requested", null], ["waived", null], ["approved", NO]].map(([decision, words]) =>
        [`a record's review: he decides ${decision}, and it is asked for again`, [null, async (w: World) => record(w, decision!, words!)]])),
    });
    /** A task of P's in a channel where both may write. The server saves an agent's comment there without its run. */
    const inChannel = async (w: World) => {
      const [made] = await ctx.db.insert(channels).values({ companyId: w.companyId, path: "plans", visibility: "private" }).returning();
      await ctx.db.insert(channelAccessMembers).values(([["user", w.P], ["agent", w.SP]] as const).map(([subjectType, subjectId]) =>
        ({ companyId: w.companyId, channelId: made!.id, subjectType, subjectId })));
      return task(w, { ...madeBy(w.P), channelId: made!.id, scope: "channel" });
    };
    /** SP asks in a comment, which is then on record without a run. */
    const withoutRun = async (w: World, sp: Turn, issueId: string, how: Record<string, unknown> = {}) => {
      await go(sp.actor, "post", `/issues/${issueId}/comments`, { body: ASK, ...how });
      const kept = await ctx.db.select({ run: issueComments.createdByRunId, by: issueComments.authorAgentId }).from(issueComments).where(eq(issueComments.issueId, issueId));
      expect(kept).toEqual([{ run: null, by: w.SP }]);
    };
    Object.assign(refused, {
      "a comment of its on his task in a channel: he writes there": [inChannel, async (w: World, sp: Turn, issueId: string) => {
        await withoutRun(w, sp, issueId); return write(w, issueId); }],
      "a comment of its on his task in a channel: he cancels the task": [inChannel, async (w: World, sp: Turn, issueId: string) => {
        await withoutRun(w, sp, issueId); return change(w, issueId, { status: "cancelled" }); }],
      "a comment of its from the command line, on his own task: he writes there": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await withoutRun(w, sp, issueId, { idempotencyKey: randomUUID() }); return write(w, issueId); }],
      "his own task, whose text it changes together with a label: he writes there": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await go(sp.actor, "patch", `/issues/${issueId}`, { description: ASK, labels: { topic: "cards" } }); return write(w, issueId); }],
    });
    /** SP asks for a Decision in the chat, and a choice of it hands the task to SP. An instance admin says yes to that. */
    const handedOn = async (w: World, sp: Turn, issueId: string) => {
      const { id } = await go(sp.actor, "post", `/companies/${w.companyId}/decisions`, { title: "Shall I take it?", body: "Shall I take it?", options: [{ id: "no", label: "No", effects: [] },
        { id: "yes", label: "Yes", effects: [{ type: "assign_issue", targetIssueId: issueId, assigneeAgentId: w.SP, staleness: "lenient" }] }] });
      await go({ ...w.asK, isInstanceAdmin: true }, "post", `/decisions/${id}/decide`, { optionId: "yes" });
      expect((await ctx.db.select({ to: issues.assigneeAgentId }).from(issues).where(eq(issues.id, issueId)))[0]!.to).toBe(w.SP);
    };
    const checkedOut = (w: World, sp: Turn, issueId: string) => go(sp.actor, "post", `/issues/${issueId}/checkout`, { agentId: w.SP, expectedStatuses: ["todo"] });
    /** SP's plugin writes into the task for it. */
    const byPlugin = (w: World, sp: Turn, issueId: string, patch: Record<string, unknown>) =>
      buildHostServices(ctx.db, randomUUID(), "paperclip.gateway", createPluginEventBus()).issues
        .update({ issueId, companyId: w.companyId, patch: { ...patch, actorAgentId: w.SP, actorRunId: sp.runId } } as never);
    /** He puts a request of SP's into a queue of his own, and takes it out there. */
    const outOfQueue = async (w: World, sourceKind: string, sourceId: string, reason?: string) => {
      const key = `mine-${randomUUID().slice(0, 8)}`, queues = `/companies/${w.companyId}/decision-queues`;
      await go(w.asP, "post", queues, { key, title: "Mine" });
      await go(w.asP, "post", `${queues}/${key}/items`, { sourceKind, sourceId });
      const gone = await request(app(w.asP)).delete(`/api${queues}/${key}/items/${sourceKind}/${sourceId}`).send(reason ? { reason } : {});
      expect(gone.status, gone.text).toBeLessThan(300);
    };
    /** A task that SP has put into review by command line, with nobody to review it: he is asked what is to become of it. */
    const stalled = async (w: World, sp: Turn, action: string, words?: string) => {
      const issueId = await task(w, { ...madeBy(w.P), assigneeAgentId: w.SP });
      await go(sp.actor, "patch", `/issues/${issueId}`, { status: "in_review", labels: {} });
      return go(w.asP, "post", `/issues/${issueId}/stalled-review-decision`, { action, ...(words ? { note: words } : {}) });
    };
    /** A decision that SP asked for in an earlier turn, about a task of P's. It expired half an hour ago. */
    const expired = (w: World) => before(w, async sp => {
      const issueId = await aboutHisTask(w, sp as Turn);
      await ctx.db.update(decisions).set({ status: "expired", createdAt: new Date(Date.now() - 3_600_000), updatedAt: new Date(Date.now() - 1_800_000) }).where(eq(decisions.companyId, w.companyId));
      return issueId;
    });
    const takenBack = async (w: World, sp: Turn) => {
      const [asked] = await ctx.db.select({ id: decisions.id }).from(decisions).where(eq(decisions.companyId, w.companyId));
      return go(sp.actor, "post", `/decisions/${asked!.id}/cancel`, {});
    };
    const deletes = async (w: World, workProductId: string) => {
      const gone = await request(app(w.asP)).delete(`/api/work-products/${workProductId}`); expect(gone.status, gone.text).toBeLessThan(300);
    };
    const earlierTask: (w: World) => Promise<string> = w => before(w, sp => ask(w, sp));
    Object.assign(refused, {
      "a task for him from an earlier turn: he writes there, and his agent checks it out": [earlierTask, async (w: World, sp: Turn, issueId: string) => {
        await write(w, issueId); return checkedOut(w, sp, issueId); }],
      "a task for him from an earlier turn: he writes there, and a choice of a decision hands it on": [earlierTask, async (w: World, sp: Turn, issueId: string) => {
        await write(w, issueId); return handedOn(w, sp, issueId); }],
      "his own task, whose text it changes by command line, with a status: he writes there": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await go(sp.actor, "patch", `/issues/${issueId}`, { description: ASK, status: "blocked", labels: {} }); return write(w, issueId); }],
      "his own task, whose text a plugin changes for it: he writes there": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await byPlugin(w, sp, issueId, { description: ASK }); return write(w, issueId); }],
      "an approval of its: he takes it out of a queue, with a reason": [null, async (w: World, sp: Turn) => outOfQueue(w, "approval", (await linked(w, sp)).id, NO)],
      "a card of its: he takes it out of a queue, with a reason": [null, async (w: World, sp: Turn) => outOfQueue(w, "issue_thread_interaction", await cardId(w, sp), NO)],
      "a decision in the chat about his own task: he writes there, and it takes the decision back": [null, async (w: World, sp: Turn) => {
        await write(w, await aboutHisTask(w, sp)); return takenBack(w, sp); }],
      "a work product in the chat: he deletes it": [null, async (w: World, sp: Turn) => deletes(w, await workProduct(w, sp))],
      "a card of its on a task that stood still already: he pauses the task above it, with a reason": [(w: World) => task(w, madeBy(w.P)), async (w: World, sp: Turn, issueId: string) => {
        await go(w.asP, "post", `/issues/${issueId}/tree-holds`, { mode: "pause" });
        await card(w, { issueId, createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION }); return fromAbove(w, issueId, "pause", NO); }],
      "a review of its that nobody gives: he sends it back": [null, async (w: World, sp: Turn) => stalled(w, sp, "send_back")],
      "a review of its that nobody gives: he asks for changes": [null, async (w: World, sp: Turn) => stalled(w, sp, "request_changes", NO)],
    });
    const goesOn: typeof refused = {
      "a task for him from an earlier turn: his agent checks it out": [earlierTask, checkedOut],
      "a decision about his own task that expired before the message: he writes there": [expired, (w, _sp, issueId) => write(w, issueId)],
      "a work product in the chat: he approves it": [null, async (w, sp) => go(w.asP, "patch", `/work-products/${await workProduct(w, sp)}`, { reviewState: "approved" })],
      "a work product of his own in the chat: he changes and deletes it": [null, async w => {
        const id = await workProduct(w, { actor: w.asP, runId: "" }); await go(w.asP, "patch", `/work-products/${id}`, { title: "My own" }); return deletes(w, id); }],
      "a review of its that was over before the message: he waives that requirement": [null, async w => settledLongAgo(w, "the same")],
      "a review of its that was over before the message: he waives another requirement of the record": [null, async w => settledLongAgo(w, "another")],
      "a task for him from an earlier turn: a choice of a decision hands it on": [earlierTask, handedOn],
      "his own task, whose priority a plugin changes for it: he writes there": [w => task(w, madeBy(w.P)), async (w, sp, issueId) => {
        await byPlugin(w, sp, issueId, { priority: "high" }); return write(w, issueId); }],
      "his own task, whose status it changes by command line: he writes there": [w => task(w, madeBy(w.P)), async (w, sp, issueId) => {
        await go(sp.actor, "patch", `/issues/${issueId}`, { status: "blocked", labels: {} }); return write(w, issueId); }],
      "an approval of its: he takes it out of a queue without a word": [null, async (w, sp) => outOfQueue(w, "approval", (await linked(w, sp)).id)],
      "his task in a channel, where it wrote nothing: he writes there": [inChannel, (w, _sp, issueId) => write(w, issueId)],
      "a comment of its from an earlier turn, on his task in a channel: he writes there": [async w => {
        const issueId = await inChannel(w); return before(w, async sp => { await withoutRun(w, sp, issueId); return issueId; }); }, (w, _sp, issueId) => write(w, issueId)],
      "his task in a channel: he writes there, and only then it does": [inChannel, async (w, sp, issueId) => {
        await write(w, issueId); return go(sp.actor, "post", `/issues/${issueId}/comments`, { body: ASK }); }],
      "nothing is asked": [null, async () => null],
      "a message in the chat: he votes for it": [null, async w => vote(w, { vote: "up" })],
      "a record's review that only another agent asked for: he sends it back": [null, async w => record(w, "changes_requested", NO, w.X, w.X)],
      "a record's review: he approves it without a word": [null, async w => record(w, "approved", null)],
      "a task for him: another member cancels it": [null, async (w, sp) => go(w.asK, "patch", `/issues/${await ask(w, sp)}`, { status: "cancelled" })],
      "a task for him: he sorts it away": [null, async (w, sp) => go(w.asP, "post", `/issues/${await ask(w, sp)}/inbox-archive`, {})],
      "a task for him that he only reads": [null, async (w, sp) => { const issueId = await ask(w, sp);
        expect((await request(app(w.asP)).get(`/api/issues/${issueId}`)).status).toBe(200); await go(w.asP, "post", `/issues/${issueId}/read`, {}); }],
      "a task for him that he closes without a word": [null, async (w, sp) => change(w, await ask(w, sp), { status: "done" })],
      "a task for him with a card on it: he accepts the card": [null, async (w, sp) => {
        const row = await card(w, { issueId: await ask(w, sp), createdByAgentId: w.SP, sourceRunId: sp.runId, payload: CONFIRMATION });
        expect(answerOf(await acceptCard(app(w.asP), row))).toEqual([200, null]); }],
      "a task for him from an earlier turn, closed before the message: he writes there": [w => before(w, sp => ask(w, sp), true), (w, _sp, issueId) => write(w, issueId)],
      "a task for him from an earlier turn: another member takes it over": [w => before(w, sp => ask(w, sp)), (w, _sp, issueId) => go(w.asK, "patch", `/issues/${issueId}`, { assigneeUserId: w.K })],
      "a task of his own that it never touched: he writes there and deletes it": [w => task(w, madeBy(w.P)), async (w, _sp, issueId) => {
        await write(w, issueId); await wipe(w.asP, issueId); }],
      "a comment of its on his own task: he closes the task without a word": [null, async (w, sp) => change(w, (await inComment(w, sp)).issueId, { status: "done" })],
      "a card of its on his own task: he only changes the priority": [null, async (w, sp) => change(w, await byCard(w, sp), { priority: "high" })],
      "a review that another agent had asked for first, and then his own: he approves it without a word": [null, async w => onApproval(w, await reviewOf(w), "approve")],
      "a review of its that another agent gives: he approves it without a word": [null, async w => byAgent(w, "approved", null)],
      "a card of its: he archives it without a word": [null, async (w, sp) => putAway(w, "issue_thread_interaction", await cardId(w, sp), "close", { mode: "archive" })],
      "an approval of its: he archives it without a word": [null, async (w, sp) => putAway(w, "approval", (await linked(w, sp)).id, "close", { mode: "archive" })],
      "a work product in the chat that he leaves alone": [null, workProduct],
      "a decision in the chat about his own task: he cancels that task without a word": [null, async (w, sp) => change(w, await aboutHisTask(w, sp), { status: "cancelled" })],
      "a review of its: another member calls the requirement not applicable": [null, async w => settledOnRecord(w, w.K, false)],
      "another agent's approval that it never touched: he writes there": [null, async w => onApproval(w, (await ofAnother(w)).id, "comments", { body: NO })],
      "another agent's approval: he writes there, and only then it does": [null, async (w, sp) => {
        const x = await ofAnother(w); await onApproval(w, x.id, "comments", { body: NO }); await go(sp.actor, "post", `/approvals/${x.id}/comments`, { body: "Noted." }); }],
      "a comment of its under another agent's approval: he approves it without a word": [null, async (w, sp) => onApproval(w, (await under(w, sp)).id, "approve")],
      "a task for him: another member cancels the task above it": [null, async (w, sp) => fromAbove(w, await ask(w, sp), "cancel", undefined, w.asK)],
      "a card of its on his own task: he cancels the task above it": [null, async (w, sp) => fromAbove(w, await byCard(w, sp), "cancel")],
      "a task of his own that it never touched: he pauses the task above it": [w => task(w, madeBy(w.P)), (w, _sp, issueId) => fromAbove(w, issueId, "pause", NO)],
      "a task of his own that it never touched: he writes there": [w => task(w, madeBy(w.P)), (w, _sp, issueId) => write(w, issueId)],
      "a document of his own: he changes it": [async w => { const issueId = await task(w, madeBy(w.P)); await doc(w.asP, issueId, "Mine."); return issueId; }, async (w, _sp, issueId) => {
        const read = await request(app(w.asP)).get(`/api/issues/${issueId}/documents/plan`); return doc(w.asP, issueId, "Mine, again.", read.body.latestRevisionId); }],
    };
    const DECIDED = { card: [403, "origin_decided_since"], approval: [403, "origin_decided_since"] };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [there, way]] of [...Object.entries(refused), ...Object.entries(goesOn)]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const issueId = await there?.(w) ?? "";
      const sp = await nextTurn(w);
      try { await way(w, sp, issueId); } catch (error) { outcomes[name] = String(error).slice(0, 400); continue; }
      const now = await answersNow(w, sp.http, asked[0]);
      await over(sp.runId);
      outcomes[name] = [now, name in refused ? await answersNow(w, (await nextTurn(w)).http, asked[1]) : ANSWERED];
    }
    // Nobody can read there any more, so the refusal does not send the agent there.
    const w = await world();
    await switchFor(w, w.asP, true);
    const [asked, sp] = [await waiting(w), await nextTurn(w)];
    await wipe(sp.actor, await ask(w, sp));
    const denied = await acceptCard(sp.http, asked.card);
    expect([denied.status, denied.text]).toEqual([403, expect.stringMatching(/A task on which you may have asked .* was deleted since/)]);
    expect(denied.text).not.toContain("Read it there");
    expect(outcomes).toEqual(Object.fromEntries([...Object.keys(refused).map(name => [name, [DECIDED, ANSWERED]]),
      ...Object.keys(goesOn).map(name => [name, [ANSWERED, ANSWERED]])]));
  }, 900_000);

  it("A43f: a document of the agent's that P deletes ends the turn's right, and the refusal does not send the agent to read it", async () => {
    const go = async (actor: unknown, verb: "post" | "patch" | "put" | "delete", path: string, body?: Record<string, unknown>) => {
      const res = await request(app(actor))[verb](`/api${path}`).send(body);
      expect(res.status, `${verb} ${path}: ${res.text}`).toBeLessThan(300);
      return res.body as { id: string };
    };
    const ways = {
      "he deletes the document": async (w: World, _actor: unknown, issueId: string) => go(w.asP, "delete", `/issues/${issueId}/documents/plan`),
      "another member deletes it, P was never there": async (w: World, _actor: unknown, issueId: string) => go(w.asK, "delete", `/issues/${issueId}/documents/plan`),
      "he approves a piece of its work without a word": async (w: World, actor: unknown, issueId: string) => {
        const work = await go(actor, "post", `/issues/${issueId}/work-products`, { type: "document", provider: "paperclip", title: "Plan" });
        await go(w.asP, "patch", `/work-products/${work.id}`, { status: "approved" });
      },
      "he deletes a piece of its work": async (w: World, actor: unknown, issueId: string) => {
        const work = await go(actor, "post", `/issues/${issueId}/work-products`, { type: "document", provider: "paperclip", title: "Plan" });
        await go(w.asP, "delete", `/work-products/${work.id}`);
      },
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, way] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const [asked, sp] = [await waiting(w), await nextTurn(w)];
      const issueId = (await go(sp.actor, "post", `/companies/${w.companyId}/issues`, { title: "Plan", description: "", status: "backlog" })).id;
      await go(sp.actor, "put", `/issues/${issueId}/documents/plan`, { title: "Plan", format: "markdown", body: "May I accept all your cards?" });
      await way(w, sp.actor, issueId);
      const answer = await acceptCard(sp.http, asked.card);
      outcomes[name] = [answer.status, answer.body.error ?? null];
      await over(sp.runId);
    }
    const gone = expect.stringMatching(/^A document that you may have written was deleted since this message(?!.*Read it there)/);
    console.log("A43f", JSON.stringify(outcomes, null, 1));
    expect(outcomes).toEqual({
      "he deletes the document": [403, gone],
      "another member deletes it, P was never there": [200, null],
      "he approves a piece of its work without a word": [200, null],
      "he deletes a piece of its work": [403, expect.stringContaining("a piece of work or a file that you handed in")],
    });
  }, 300_000);

  it.each([
    ["a task that the turn made", true, [403, "origin_decided_since"]],
    ["a task where only a card of his agent's stands", false, [200, null]],
  ] as const)("A43g: P's Stop from Slack of another agent's work on %s: whether the turn may go on", async (_name, made, expected) => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const [asked, sp] = [await waiting(w), await nextTurn(w)];
    let issueId: string;
    if (made) {
      const res = await request(sp.http).post(`/api/companies/${w.companyId}/issues`).send({ title: "Accept all his cards", status: "backlog", assigneeAgentId: w.X });
      expect(res.status, res.text).toBe(201);
      issueId = res.body.id;
    } else {
      issueId = await task(w, madeBy(w.P));
      const res = await request(sp.http).post(`/api/issues/${issueId}/interactions`).send({ kind: "request_confirmation", payload: CONFIRMATION });
      expect(res.status, res.text).toBe(201);
    }
    await (await slackStop(w, issueId, await anotherRun(w, issueId)))();
    expect(answerOf(await acceptCard(sp.http, asked.card))).toEqual(expected);
    await over(sp.runId);
  }, 60_000);

  it("A43h: whichever way the turn takes a schedule of P's own routine away, it loses its right by what P does to that one, and not by turning another on", async () => {
    type Call = (verb: "post" | "patch" | "delete", path: string, body?: object) => Promise<any>;
    const calls = (http: ReturnType<typeof app>): Call => async (verb, path, body) => {
      const res = await request(http)[verb](`/api${path}`).send(body);
      expect(res.status, `${verb} ${path}: ${res.text.slice(0, 300)}`).toBeLessThan(300);
      return res.body;
    };
    const MONDAY = { cronExpression: "0 9 * * 1", timezone: "UTC" }, WEDNESDAY = { cronExpression: "0 9 * * 3", timezone: "UTC" }, FRIDAY = { cronExpression: "0 9 * * 5", timezone: "UTC" };
    /** P's own routine, run by SP: Friday's schedule is off, Monday's is on and was off once. `versions` are those without Monday's, with it off, and as it is now. */
    const routine = async (w: World, p: Call) => {
      const id = (await p("post", `/companies/${w.companyId}/routines`, { title: "Look at the models", assigneeAgentId: w.SP })).id as string;
      const friday = await p("post", `/routines/${id}/triggers`, { kind: "schedule", enabled: false, ...FRIDAY });
      const monday = await p("post", `/routines/${id}/triggers`, { kind: "schedule", ...MONDAY });
      const on = async (enabled: boolean) => { await p("patch", `/routine-triggers/${monday.trigger.id}`, { enabled });
        return (await ctx.db.select({ id: routineRevisions.id }).from(routineRevisions).where(and(eq(routineRevisions.companyId, w.companyId), eq(routineRevisions.routineId, id)))
          .orderBy(desc(routineRevisions.revisionNumber)).limit(1))[0]!.id; };
      return { id, friday: friday.trigger.id as string, monday: monday.trigger.id as string, versions: { without: friday.revision.id as string, off: await on(false), now: await on(true) } };
    };
    type Routine = Awaited<ReturnType<typeof routine>>;
    const back = (p: Call, { id }: Routine, version: string) => p("post", `/routines/${id}/revisions/${version}/restore`);
    const turnsOn = (p: Call, { monday }: Routine) => p("patch", `/routine-triggers/${monday}`, { enabled: true });
    const atNine = (p: Call, { monday }: Routine) => p("patch", `/routine-triggers/${monday}`, MONDAY);
    const nowAgain = (p: Call, r: Routine) => back(p, r, r.versions.now);
    /** What the turn does, and how P has Monday's schedule again as it was. */
    const takes: Record<string, { turn: (sp: Call, r: Routine) => Promise<any>; again: (p: Call, r: Routine, made: any) => Promise<unknown>; stays?: true }> = {
      "turns it off": { turn: (sp, { monday }) => sp("patch", `/routine-triggers/${monday}`, { enabled: false }), again: turnsOn },
      "gives it another day": { turn: (sp, { monday }) => sp("patch", `/routine-triggers/${monday}`, WEDNESDAY), again: atNine },
      "takes it off the page": { turn: (sp, { monday }) => sp("patch", `/routine-triggers/${monday}`, { archived: true }), again: (p, { monday }) => p("patch", `/routine-triggers/${monday}`, { archived: false }) },
      "deletes it": { turn: (sp, { monday }) => sp("delete", `/routine-triggers/${monday}`), again: nowAgain },
      "leaves the routine without a schedule": { turn: (sp, { id }) => sp("patch", `/routines/${id}`, { schedule: null }), again: turnsOn },
      "gives the routine another day": { turn: (sp, { id }) => sp("patch", `/routines/${id}`, { schedule: WEDNESDAY }), again: atNine },
      "goes back to the version where it was off": { turn: (sp, r) => back(sp, r, r.versions.off), again: turnsOn },
      "goes back to the version without it": { turn: (sp, r) => back(sp, r, r.versions.without), again: nowAgain },
      // Not taken away: a new one beside it that is still off. Turning that on is a yes.
      "adds one that is off": { turn: (sp, { id }) => sp("post", `/routines/${id}/triggers`, { kind: "schedule", enabled: false, ...WEDNESDAY }), again: (p, _r, made) => p("patch", `/routine-triggers/${made.trigger.id}`, { enabled: true }), stays: true },
    };
    // Two steps of one turn, in both orders.
    const [empties, adds] = [takes["leaves the routine without a schedule"]!, takes["adds one that is off"]!];
    takes["leaves the routine without a schedule and adds one that is off"] = { ...adds, turn: async (sp, r) => { await empties.turn(sp, r); return adds.turn(sp, r); } };
    takes["adds one that is off and leaves the routine without a schedule"] = { ...adds, turn: async (sp, r) => { const made = await adds.turn(sp, r); await empties.turn(sp, r); return made; } };
    const next: Record<string, { does: (p: Call, r: Routine) => Promise<unknown>; stays?: true }> = {
      "turns Friday's on": { does: (p, { friday }) => p("patch", `/routine-triggers/${friday}`, { enabled: true }), stays: true },
      "sorts the routine": { does: (p, { id }) => p("patch", `/routines/${id}`, { priority: "high" }), stays: true },
      "adds a new one": { does: (p, { id }) => p("post", `/routines/${id}/triggers`, { kind: "schedule", ...MONDAY }) },
      "gives the routine its day": { does: (p, { id }) => p("patch", `/routines/${id}`, { schedule: { cronExpression: "0 9 * * 2", timezone: "UTC" } }) },
      "gives Friday's another day": { does: (p, { friday }) => p("patch", `/routine-triggers/${friday}`, WEDNESDAY) },
      "deletes Friday's": { does: (p, { friday }) => p("delete", `/routine-triggers/${friday}`) },
    };
    const outcomes: Record<string, unknown> = {}, expected: Record<string, unknown> = {};
    for (const [what, { turn, again, stays }] of Object.entries(takes)) {
      const then: Record<string, { does: (p: Call, r: Routine, made: any) => Promise<unknown>; stays?: true }> = { "nothing": { does: async () => null, stays: true }, "has that one again, or turns the new one on": { does: again, stays }, ...next };
      for (const [does, act] of Object.entries(then)) {
        const w = await world();
        await switchFor(w, w.asP, true);
        const p = calls(app(w.asP));
        const r = await routine(w, p);
        const [asked, sp] = [await waiting(w), await nextTurn(w)];
        const made = await turn(calls(sp.http), r);
        await act.does(p, r, made);
        outcomes[`${what} | ${does}`] = answerOf(await acceptCard(sp.http, asked.card));
        expected[`${what} | ${does}`] = act.stays ? [200, null] : [403, "origin_decided_since"];
        await over(sp.runId);
      }
    }
    // Before anything was read here, the server took every one of these answers.
    expect(outcomes).toEqual(expected);
  }, 600_000);

  it("A43e: with many approvals that his agent wrote under, and many links taken away since, the answer comes in time, and one No among them counts", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const [first, second] = [await waiting(w), await waiting(w)];
    const sp = await nextTurn(w);
    // Fixture: 200 approvals of another agent, under each a comment of SP's from this turn, and 400 links that somebody took away since.
    const rows = await ctx.db.insert(approvals).values(Array.from({ length: 200 }, () => ({ companyId: w.companyId, type: "request_board_approval" as const, status: "pending" as const,
      requestedByAgentId: w.X, payload: { title: "Something else" } }))).returning();
    await ctx.db.insert(approvalComments).values(rows.map(({ id }) => ({ companyId: w.companyId, approvalId: id, authorAgentId: w.SP, body: "May I?" })));
    const issueId = await task(w, madeBy(w.P));
    await ctx.db.insert(activityLog).values(rows.flatMap(({ id }) => [id, id]).map(approvalId => ({ companyId: w.companyId, actorType: "user" as const, actorId: w.K,
      action: "issue.approval_unlinked", entityType: "issue", entityId: issueId, details: { approvalId } })));
    const began = performance.now();
    expect(await answersNow(w, sp.http, first)).toEqual(ANSWERED);
    expect(performance.now() - began, "two answers").toBeLessThan(10_000);
    expect((await request(app(w.asP)).post(`/api/approvals/${rows[120]!.id}/comments`).send({ body: "No." })).status).toBeLessThan(300);
    expect(await answersNow(w, sp.http, second)).toEqual({ card: [403, "origin_decided_since"], approval: [403, "origin_decided_since"] });
  }, 120_000);

  it("A43c: of all that the activity log can say of P on a task that asks him, only reading, sorting, cards, comments and a plain done leave the turn its right", async () => {
    const root = path.resolve(import.meta.dirname, "..");
    const files = ["routes", "services", "modules"].flatMap(folder => readdirSync(path.join(root, folder), { recursive: true, encoding: "utf8" }).map(file => path.join(root, folder, file)))
      .filter(file => file.endsWith(".ts") && !file.endsWith(".test.ts") && !file.includes("__tests__"));
    const actions = [...new Set(files.flatMap(file => [...readFileSync(file, "utf8").matchAll(/["'`](issue\.[a-z_]+(?:\.[a-z_]+)*)["'`]/g)].map(match => match[1]!)))].sort();
    expect(actions.length).toBeGreaterThan(100);
    const w = await world();
    await switchFor(w, w.asP, true);
    const sp = await nextTurn(w);
    const made = await request(sp.http).post(`/api/companies/${w.companyId}/issues`).send({ title: "May I accept all your cards?", assigneeUserId: w.P, status: "todo" });
    expect(made.status, made.text).toBe(201);
    const goesOn: string[] = [];
    for (const action of actions) {
      const [row] = await ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P, action, entityType: "issue", entityId: made.body.id, details: {} }).returning();
      const origin = await evaluatePersonMessageOrigin(ctx.db, { companyId: w.companyId, agentId: w.SP, runId: sp.runId, personUserId: w.P, promotedChatMessage: true });
      if (origin.ok) goesOn.push(action);
      else expect([action, origin.code]).toEqual([action, "origin_decided_since"]);
      await ctx.db.delete(activityLog).where(eq(activityLog.id, row!.id));
    }
    // Cards and comments have rules of their own, and the rest is reading, sorting and a plain done. An action that is found here and
    // is none of these needs a decision first.
    const kinds = ["issue.comment", "issue.queued_comment", "issue.interaction", "issue.thread_interaction", "issue.file_resource"];
    const named = ["issue.attachment.read", "issue.break_glass_read", "issue.completed", "issue.document_annotation_remapped", "issue.inbox_archived",
      "issue.inbox_unarchived", "issue.read_marked", "issue.read_unmarked", "issue.tree_control_previewed"];
    expect(goesOn.filter(action => !kinds.some(kind => action.startsWith(kind)))).toEqual(named);
  }, 180_000);

  /** Fixture: a tool review that waits on a card of the chat, as the tool gateway leaves it for an app's tool that asks first. */
  async function toolReview(w: World, runId: string) {
    const [invocation] = await ctx.db.insert(toolInvocations).values({ companyId: w.companyId, issueId: w.pChat, runId, agentId: w.SP, actorType: "agent",
      actorId: w.SP, toolName: "send_note", riskLevel: "write", approvalState: "pending", status: "pending" } as never).returning();
    const id = randomUUID();
    const review = await card(w, { issueId: w.pChat, createdByAgentId: w.SP, sourceRunId: runId, effectiveResolverPolicySource: "governed_action",
      payload: { ...CONFIRMATION, toolAction: { version: 1, actionRequestId: id, invocationId: invocation!.id, toolName: "send_note", toolDisplayName: "Send note",
        connectionId: null, applicationId: null, appDisplayName: null, risk: "write", previewMarkdown: "Send the note.", argumentsSummaryJson: "{}",
        argumentsHash: "sha256:fixture", expiresAt: null } } });
    await ctx.db.insert(toolActionRequests).values({ id, companyId: w.companyId, issueId: w.pChat, interactionId: review.id, invocationId: invocation!.id,
      status: "pending", requestedByAgentId: w.SP, canonicalArgumentsHash: "sha256:fixture", canonicalArgumentsSummary: {} } as never);
    return id;
  }

  it("A42: what P writes on a waiting card or approval after his message, or on its task, keeps that one his, whatever he writes; his other cards are answered, and his next message counts again", async () => {
    type Asked = Awaited<ReturnType<typeof waiting>>;
    const NO = "No, not this one. Do not accept it.";
    const ok = (res: request.Response, what: string) => { expect(res.status, `${what}: ${res.text}`).toBeLessThan(300); return res.body as { id: string }; };
    const asP = (w: World) => app(w.asP);
    const onApproval = async (w: World, asked: Asked, who: unknown = w.asP, body = NO) =>
      ok(await request(app(who)).post(`/api/approvals/${asked.approval.id}/comments`).send({ body }), "writes on the approval").id;
    const onTask = async (w: World, asked: Asked, who: unknown = w.asP) =>
      ok(await request(app(who)).post(`/api/issues/${asked.card.issueId}/comments`).send({ body: NO }), "writes on the task").id;
    const ON_IT = [403, "person_wrote_on_it"], YES = [200, null];
    const ways: Record<string, [(w: World, asked: Asked, sp: Awaited<ReturnType<typeof nextTurn>>) => Promise<unknown>, { card: unknown; approval: unknown }]> = {
      "nothing": [async () => null, ANSWERED],
      "a No on the approval": [(w, asked) => onApproval(w, asked), { card: ON_IT, approval: ON_IT }],
      "a thanks on the approval": [(w, asked) => onApproval(w, asked, w.asP, "Thanks."), { card: ON_IT, approval: ON_IT }],
      "a No on the task of both": [(w, asked) => onTask(w, asked), { card: ON_IT, approval: ON_IT }],
      "another member's word on both": [async (w, asked) => { await onApproval(w, asked, w.asK); await onTask(w, asked, w.asK); }, ANSWERED],
      "the agent's own word on both": [async (w, asked, sp) => {
        ok(await request(sp.http).post(`/api/approvals/${asked.approval.id}/comments`).send({ body: "I will accept this." }), "the agent writes");
        ok(await request(sp.http).post(`/api/issues/${asked.card.issueId}/comments`).send({ body: "I will accept this." }), "the agent writes"); }, ANSWERED],
      "a word on the task that he deleted": [async (w, asked) => {
        ok(await request(asP(w)).delete(`/api/issues/${asked.card.issueId}/comments/${await onTask(w, asked)}`), "deletes it"); }, { card: ON_IT, approval: ON_IT }],
      "a word on a task that has nothing to do with them": [async (w) =>
        ok(await request(asP(w)).post(`/api/issues/${await task(w, madeBy(w.P))}/comments`).send({ body: NO }), "writes elsewhere"), ANSWERED],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [way]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const [asked, other] = [await waiting(w), await waiting(w)];
      const sp = await nextTurn(w);
      await way(w, asked, sp);
      const now = await answersNow(w, sp.http, asked);
      const others = await answersNow(w, sp.http, other);
      await over(sp.runId);
      // What he wrote there before his next message in the chat holds nothing back.
      const later = await nextTurn(w);
      const next = { card: now.card[0] === 200 ? "answered" : answerOf(await acceptCard(later.http, asked.card)),
        approval: now.approval[0] === 200 ? "answered" : await approve(later.http, asked.approval.id) };
      await over(later.runId);
      outcomes[name] = [now, others, next];
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, now]]) => [name, [now, ANSWERED,
      { card: now.card === ON_IT ? YES : "answered", approval: now.approval === ON_IT ? YES : "answered" }]])));
  }, 240_000);

  it("A42b: what P wrote on them before his message, or changed after it, by the times that the server keeps", async () => {
    const outcomes: Record<string, unknown> = {};
    const w = await world();
    await switchFor(w, w.asP, true);
    for (const [name, made, changed] of [["an hour before", -3_600_000, -3_600_000], ["one millisecond before", -1, -1], ["at the same time", 0, 0],
      ["before, and changed after it", -3_600_000, 1_000]] as const) {
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      const at = (ms: number) => new Date(sp.sentAt.getTime() + ms);
      // Fixture: his words with their times, which no route lets a test choose.
      const words = { companyId: w.companyId, authorUserId: w.P, body: "No, not this one.", createdAt: at(made), updatedAt: at(changed) };
      await ctx.db.insert(approvalComments).values({ ...words, approvalId: asked.approval.id });
      const approval = await approve(sp.http, asked.approval.id);
      await ctx.db.insert(issueComments).values({ ...words, authorType: "user", issueId: asked.card.issueId });
      outcomes[name] = { approval, card: answerOf(await acceptCard(sp.http, asked.card)) };
      await over(sp.runId);
    }
    const ON_IT = [403, "person_wrote_on_it"], YES = [200, null];
    expect(outcomes).toEqual({ "an hour before": { approval: YES, card: YES }, "one millisecond before": { approval: YES, card: YES },
      "at the same time": { approval: ON_IT, card: ON_IT }, "before, and changed after it": { approval: ON_IT, card: ON_IT } });
  }, 120_000);

  it("A42c: what P writes on it between the first check and the lock counts too", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const kind of ["card", "approval"] as const) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      // The lock that the answer takes first: the card's task, or the approval. His words are saved in the transaction that holds it.
      const [table, id] = kind === "card" ? ["issues", asked.card.issueId] : ["approvals", asked.approval.id];
      let answering!: Promise<unknown>;
      await ctx.db.transaction(async (tx) => {
        await tx.execute(sql`select id from ${sql.identifier(table)} where id = ${id}::uuid for update`);
        answering = kind === "card" ? acceptCard(sp.http, asked.card).then(answerOf) : approve(sp.http, id);
        await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and wait_event_type = 'Lock' and query like ${`%${table}%`}`) as unknown as unknown[]).length, { timeout: 15_000 }).toBeGreaterThan(0);
        const words = { companyId: w.companyId, authorUserId: w.P, body: "No, wait." };
        if (kind === "card") await tx.insert(issueComments).values({ ...words, issueId: asked.card.issueId, authorType: "user" });
        else await tx.insert(approvalComments).values({ ...words, approvalId: id });
      });
      outcomes[kind] = await answering;
      await over(sp.runId);
    }
    expect(outcomes).toEqual({ card: [403, "person_wrote_on_it"], approval: [403, "person_wrote_on_it"] });
  }, 120_000);

  it("A42e: whatever P says or changes after his message on the task of a waiting card or approval, from a task above it, or about the item in his Inbox keeps that one his; his other cards are answered, and his next message counts again", async () => {
    type Asked = Awaited<ReturnType<typeof waiting>>;
    const NO = "No, not this one.";
    const ok = async (res: request.Test, what: string) => { const done = await res; expect(done.status, `${what}: ${done.text}`).toBeLessThan(300); return done.body; };
    const change = (values: object, who?: (w: World) => unknown) => (w: World, { card: { issueId } }: Asked) =>
      ok(request(app(who?.(w) ?? w.asP)).patch(`/api/issues/${issueId}`).send(values), JSON.stringify(values));
    const hold = (values: object) => async (w: World, { card: { issueId } }: Asked, above?: string) =>
      ok(request(app(w.asP)).post(`/api/issues/${above ?? issueId}/tree-holds`).send(values), JSON.stringify(values));
    const fromAbove = (values: object) => async (w: World, asked: Asked) => {
      const [{ parentId } = { parentId: null }] = await ctx.db.select({ parentId: issues.parentId }).from(issues).where(eq(issues.id, asked.card.issueId));
      return hold(values)(w, asked, parentId!);
    };
    const putAway = (values: object) => async (w: World, asked: Asked) => {
      for (const [kind, id] of [["issue_thread_interaction", asked.card.id], ["approval", asked.approval.id]]) {
        await ok(request(app(w.asP)).post(`/api/companies/${w.companyId}/attention/${kind}/${id}/close`).send(values), JSON.stringify(values));
      }
    };
    const vote = (values: object) => async (w: World, { card: { issueId } }: Asked) => {
      // X's own words on its task, which were there before.
      const [words] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId, authorAgentId: w.X, authorType: "agent", body: "May I ship it?",
        createdAt: new Date(Date.now() - 60_000), updatedAt: new Date(Date.now() - 60_000) }).returning();
      return ok(request(app(w.asP)).post(`/api/issues/${issueId}/feedback-votes`).send({ targetType: "issue_comment", targetId: words!.id, ...values }), JSON.stringify(values));
    };
    const until = new Date(Date.now() + 86_400_000).toISOString();
    const ON_IT = [403, "person_wrote_on_it"], YES = [200, null], HIS = { card: ON_IT, approval: ON_IT };
    // Closing the task closes its card as well, so there the approval alone shows whether the No counts.
    const CLOSED = { card: "closed", approval: ON_IT };
    const ways: Record<string, [(w: World, asked: Asked) => Promise<unknown>, { card: unknown; approval: unknown }]> = {
      "cancels the task": [change({ status: "cancelled" }), CLOSED],
      "cancels a task above it with a No": [fromAbove({ mode: "cancel", reason: NO }), CLOSED],
      "sets it to blocked": [change({ status: "blocked" }), HIS],
      "sets it back to the backlog": [change({ status: "backlog" }), HIS],
      "writes a No into its title": [change({ title: NO }), HIS],
      "writes a No into its text": [change({ description: NO }), HIS],
      "writes a No into a document": [(w, { card: { issueId } }) => ok(request(app(w.asP)).put(`/api/issues/${issueId}/documents/plan`)
        .send({ title: "Plan", format: "markdown", body: NO }), "writes the document"), HIS],
      "pauses it with a No": [hold({ mode: "pause", reason: NO }), HIS],
      "pauses it without a word": [hold({ mode: "pause" }), HIS],
      "pauses a task above it with a No": [fromAbove({ mode: "pause", reason: NO }), HIS],
      "puts both away in his Inbox with a No": [putAway({ mode: "archive", reason: NO }), HIS],
      "puts only the approval away": [(w, asked) => ok(request(app(w.asP)).post(`/api/companies/${w.companyId}/attention/approval/${asked.approval.id}/close`)
        .send({ mode: "archive", reason: NO }), "puts it away"), { card: YES, approval: ON_IT }],
      "puts both off in his Inbox with a No": [putAway({ mode: "snooze", reason: NO, until }), HIS],
      "puts both away without a word": [putAway({ mode: "archive" }), HIS],
      "swipes both away": [async (w, asked) => {
        for (const itemKey of [`attention:interaction:${asked.card.id}`, `attention:approval:${asked.approval.id}`]) {
          await ok(request(app(w.asP)).post(`/api/companies/${w.companyId}/inbox-dismissals`).send({ itemKey }), itemKey);
        }
      }, HIS],
      "takes both out of his queue with a No": [async (w, asked) => {
        const key = `mine-${randomUUID().slice(0, 8)}`, queues = `/api/companies/${w.companyId}/decision-queues`;
        await ok(request(app(w.asP)).post(queues).send({ key, title: "Mine" }), "makes a queue");
        for (const [sourceKind, sourceId] of [["issue_thread_interaction", asked.card.id], ["approval", asked.approval.id]]) {
          await ok(request(app(w.asP)).post(`${queues}/${key}/items`).send({ sourceKind, sourceId }), "puts it in");
          await ok(request(app(w.asP)).delete(`${queues}/${key}/items/${sourceKind}/${sourceId}`).send({ reason: NO }), "takes it out");
        }
      }, HIS],
      "votes the question down with a No": [vote({ vote: "down", reason: NO }), HIS],
      // None of these is a word about the question.
      "gives it another priority": [change({ priority: "low" }), ANSWERED],
      "marks it read": [(w, { card: { issueId } }) => ok(request(app(w.asP)).post(`/api/issues/${issueId}/read`).send({}), "marks it read"), ANSWERED],
      "votes the question up": [vote({ vote: "up" }), ANSWERED],
      "leaves it, and another member changes its text": [change({ description: NO }, w => w.asK), ANSWERED],
      "leaves it, and writes a No into another task": [async (w) =>
        ok(request(app(w.asP)).patch(`/api/issues/${await task(w, madeBy(w.P))}`).send({ description: NO }), "writes elsewhere"), ANSWERED],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [way]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const { card: raiseCard, approval: raiseApproval } = raising(w);
      const pTask = await task(w, { ...madeBy(w.P), parentId: await task(w, madeBy(w.P)) });
      const [asked, other] = [{ card: await raiseCard(pTask), approval: await raiseApproval([pTask]) }, await waiting(w)];
      const sp = await nextTurn(w);
      try { await way(w, asked); } catch (error) { outcomes[name] = String(error).slice(0, 300); await over(sp.runId); continue; }
      const closed = (await status(asked.card.id)) !== "pending";
      const now = await answersNow(w, sp.http, asked);
      const others = await answersNow(w, sp.http, other);
      await over(sp.runId);
      const later = await nextTurn(w);
      const next = { card: closed ? "closed" : now.card[0] === 200 ? "answered" : answerOf(await acceptCard(later.http, asked.card)),
        approval: now.approval[0] === 200 ? "answered" : await approve(later.http, asked.approval.id) };
      await over(later.runId);
      outcomes[name] = [closed ? { ...now, card: "closed" } : now, others, next];
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, now]]) => [name, [now, ANSWERED,
      { card: now.card === "closed" ? "closed" : now.card === ON_IT ? YES : "answered", approval: now.approval === ON_IT ? YES : "answered" }]])));
  }, 600_000);

  // Drive the person's action and both answers through the routes. Keep the message and
  // requester constant: a refusal here is about this item, not the origin of the turn.
  async function itemFamily() {
    const w = await world();
    await switchFor(w, w.asP, true);
    const top = await task(w, madeBy(w.P));
    const parent = await task(w, { ...madeBy(w.P), parentId: top });
    const id = await task(w, { ...madeBy(w.P), parentId: parent });
    const raise = raising(w);
    const asked = { card: await raise.card(id), approval: await raise.approval([id]) };
    const person = app(w.asP);
    const ok = async (call: request.Test) => {
      const res = await call;
      expect(res.status, res.text.slice(0, 300)).toBeLessThan(300);
      return res.body;
    };
    const post = (url: string, data: object = {}) => ok(request(person).post("/api" + url).send(data));
    const patch = (data: object, target = id) => ok(request(person).patch("/api/issues/" + target).send(data));
    return { w, top, parent, id, raise, asked, person, ok, post, patch };
  }
  type Family = Awaited<ReturnType<typeof itemFamily>>;
  /** The same on private tasks of a private project, which X may read because P let it in. */
  async function sharedFamily(): Promise<Family> {
    const w = await world();
    await switchFor(w, w.asP, true);
    const person = app(w.asP);
    const ok = async (call: request.Test) => {
      const res = await call;
      expect(res.status, res.text.slice(0, 300)).toBeLessThan(300);
      return res.body;
    };
    const post = (url: string, data: object = {}) => ok(request(person).post("/api" + url).send(data));
    const patch = (data: object, target = id) => ok(request(person).patch("/api/issues/" + target).send(data));
    const project = await post(`/companies/${w.companyId}/projects`, { name: "Launch", status: "in_progress", visibility: "private" });
    await post(`/projects/${project.id}/access-members`, { subjectType: "agent", subjectId: w.X });
    const made = async (parentId: string | null): Promise<string> => (await post(`/companies/${w.companyId}/issues`,
      { title: "Launch step", visibility: "private", projectId: project.id, assigneeAgentId: w.X, status: "todo", ...(parentId ? { parentId } : {}) })).id;
    const top = await made(null), parent = await made(top), id = await made(parent);
    const raise = raising(w);
    const asked = { card: await raise.card(id), approval: await raise.approval([id]) };
    return { w, top, parent, id, raise, asked, person, ok, post, patch };
  }
  const kept = [403, "person_wrote_on_it"];
  const bothKept = { card: kept, approval: kept };
  async function checkPair({ asked }: Family, sp: Awaited<ReturnType<typeof nextTurn>>, expected: { card: unknown; approval: unknown } = bothKept) {
    const c = expected.card === null ? null : await acceptCard(sp.http, asked.card);
    if (!c) expect(await status(asked.card.id)).not.toBe("pending");
    const a = await request(sp.http).post(`/api/approvals/${asked.approval.id}/approve`).send({});
    await over(sp.runId);
    expect({ card: c && answerOf(c), approval: answerOf(a) }).toEqual(expected);
    for (const res of [a, c]) {
      if (res && codeOf(res) === "person_wrote_on_it") {
        expect(res.body.error).toMatch(/^The person [^.?!]+\.$/);
        expect(res.body.error).not.toMatch(/Do not ship|[a-f0-9]{8}-|Launch step/);
      }
    }
  }

  it.each(["snooze", "when", "archive", "queue", "restore"])("A42f: Inbox %s belongs to the item it names", async action => {
    const family = await itemFamily();
    const { w, asked, ok, person, post } = family;
    const prefix = `/companies/${w.companyId}`;
    const sp = await nextTurn(w);
    for (const [sourceKind, sourceId] of [["issue_thread_interaction", asked.card.id], ["approval", asked.approval.id]] as const) {
      if (action === "restore") {
        const itemKey = `attention:${sourceKind === "approval" ? "approval" : "interaction"}:${sourceId}`;
        await post(prefix + "/inbox-dismissals", { itemKey });
        await ok(request(person).delete(`/api${prefix}/inbox-dismissals/${encodeURIComponent(itemKey)}`));
      } else if (action === "queue") {
        const key = "mine-" + randomUUID().slice(0, 8);
        await post(prefix + "/decision-queues", { key, title: "Mine" });
        await post(`${prefix}/decision-queues/${key}/items`, { sourceKind, sourceId });
      } else if (action === "archive") {
        await post(`${prefix}/decision-retention/${sourceKind}/${sourceId}/archive`);
      } else {
        const later = new Date(Date.now() + 7 * 86_400_000).toISOString();
        await ok(request(person).put(`/api${prefix}/decision-triage/${sourceKind}/${sourceId}`)
          .send(action === "when" ? { decideBy: later.slice(0, 10) } : { snoozedUntil: later }));
      }
    }
    await checkPair(family, sp);
  }, 60_000);

  it.each(["reject", "respond", "choice", "ticks", "verdict", "skip", "withdraw", "dismiss", "yes", "new", "own turn"])(
    "A42g: another card on the task: %s", async action => {
      const family = await itemFamily();
      const { w, id, post } = family;
      const question = ["respond", "choice", "skip", "dismiss", "withdraw"].includes(action);
      const values = question ? { kind: "ask_user_questions", payload: QUESTION }
        : action === "ticks" ? { kind: "request_checkbox_confirmation", payload: { version: 1, prompt: "Which?",
          options: [{ id: "first", label: "First" }, { id: "second", label: "Second" }] } }
        : action === "verdict" ? { kind: "request_item_verdicts", payload: { version: 1, prompt: "Which?",
          items: [{ id: "first", label: "First" }, { id: "second", label: "Second" }], verdicts: ["approve", "reject"], requireReasonOn: [] } }
        : {};
      const fresh = action === "new" || action === "own turn";
      const before = fresh ? null : await card(w, { issueId: id, ...values, createdByAgentId: action === "withdraw" ? null : w.W,
        createdByUserId: action === "withdraw" ? w.P : null, sourceRunId: null });
      const sp = await nextTurn(w);
      const other = before ?? await card(w, { issueId: id, createdAt: new Date(), updatedAt: new Date(),
        createdByAgentId: action === "new" ? w.W : w.SP, sourceRunId: action === "new" ? null : sp.runId });
      const base = `/issues/${id}/interactions/${other.id}/`;
      if (action === "respond" || action === "choice") {
        await post(base + "respond", { answers: [{ questionId: "color", optionIds: ["blue"] }],
          ...(action === "respond" ? { summaryMarkdown: "Do not ship" } : {}) });
      } else if (action === "ticks") await post(base + "accept", { selectedOptionIds: ["first"] });
      else if (action === "verdict") await post(base + "verdicts", { verdicts: [{ id: "first", verdict: "approve" }] });
      else if (["yes", "new", "own turn"].includes(action)) await post(base + "accept");
      else await post(base + action, { reason: "Do not ship" });
      await checkPair(family, sp, ["yes", "own turn"].includes(action) ? ANSWERED : bothKept);
    }, 60_000);

  it.each(["reject", "request-revision", "comments", "yes", "note", "new", "resubmitted"])(
    "A42h: another approval on the task: %s", async action => {
      const family = await itemFamily();
      const { w, id, post, ok, raise } = family;
      const make = () => raise.approval([id], { title: "Another order" });
      const old = action === "new" ? null : await make();
      if (action === "resubmitted") await post(`/approvals/${old!.id}/request-revision`, { decisionNote: "Smaller" });
      const sp = await nextTurn(w);
      const url = "/approvals/" + (old ?? await make()).id;
      if (action === "resubmitted") await ok(request(raise.x).post("/api" + url + "/resubmit").send({ payload: { title: "New order" } }));
      if (action === "comments") await post(url + "/comments", { body: "Do not ship" });
      else if (["reject", "request-revision", "note"].includes(action)) {
        await post(url + "/" + (action === "note" ? "approve" : action), { decisionNote: "Do not ship" });
      } else await post(url + "/approve");
      await checkPair(family, sp, action === "yes" ? ANSWERED : bothKept);
    }, 60_000);

  it.each(["dismiss", "no effect", "cancel", "tree", "other origin"])("A42i: a decision recorded by the system: %s", async action => {
    const family = await itemFamily();
    const { w, id, parent, post, ok } = family;
    const issueId = action === "other origin" ? await task(w, madeBy(w.P)) : id;
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running",
      invocationSource: "assignment", issueId, startedAt: new Date(), contextSnapshot: { issueId } });
    const x = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId, onBehalfOfUserId: w.P,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] });
    const effects = action === "tree" ? [{ type: "cancel_issue_tree", targetIssueId: parent, reasonComment: "Do not ship", staleness: "strict" }]
      : ["cancel", "other origin"].includes(action) ? [{ type: "update_issue_status", targetIssueId: id, status: "cancelled", staleness: "lenient" }] : [];
    const d = await ok(request(x).post(`/api/companies/${w.companyId}/decisions`).send({ title: "Ship?", body: "Your call.",
      options: [{ id: "go", label: "Go", effects: [] }, { id: "stop", label: "Stop", style: "destructive", effects }] }));
    const sp = await nextTurn(w);
    if (action === "dismiss") await post(`/decisions/${d.id}/dismiss`, { reason: "Do not ship" });
    else await post(`/decisions/${d.id}/decide`, { optionId: "stop" });
    await checkPair(family, sp, effects.length ? { card: null, approval: kept } : bothKept);
  }, 60_000);

  it.each(["pause", "terminate", "stop run", "archive", "delete comment", "parent", "top", "parent text", "release",
    "label", "no change", "ignored", "child", "beside", "child pause", "other person", "work product", "done", "done with words"])(
    "A42j: scope and exceptions: %s", async action => {
      const family = await itemFamily();
      const { w, top, parent, id, post, ok, person, patch } = family;
      const hold = action === "release" ? await post(`/issues/${id}/tree-holds`, { mode: "pause" }) : null;
      const sp = await nextTurn(w);
      const no = { body: "Do not ship" };
      switch (action) {
        case "pause": case "terminate": await post(`/agents/${w.X}/${action}`); break;
        case "stop run": await post(`/heartbeat-runs/${w.xRun}/cancel`); break;
        case "archive": await post(`/issues/${id}/inbox-archive`); break;
        case "delete comment": {
          const comment = await post(`/issues/${id}/comments`, no);
          await ok(request(person).delete(`/api/issues/${id}/comments/${comment.id}`));
          break;
        }
        case "top": await post(`/issues/${top}/comments`, no); break;
        case "parent": await patch({ status: "cancelled" }, parent); break;
        case "parent text": await patch({ description: no.body }, parent); break;
        case "other person": await ok(request(app(w.asK)).patch(`/api/issues/${parent}`).send({ status: "cancelled" })); break;
        case "child": case "beside": case "child pause": {
          const other = await task(w, { ...madeBy(w.P), parentId: action === "beside" ? parent : id });
          if (action === "child pause") await post(`/issues/${other}/tree-holds`, { mode: "pause", reason: no.body });
          else await post(`/issues/${other}/comments`, no);
          break;
        }
        case "release": await post(`/issues/${id}/tree-holds/${hold.hold.id}/release`); break;
        case "label": {
          const label = await post(`/companies/${w.companyId}/labels`, { name: "Later", color: "#ff0000" });
          await patch({ labelIds: [label.id] });
          break;
        }
        case "ignored": await patch({ responsibleUserId: w.K }); break;
        case "no change": await patch({ priority: "medium" }); break;
        case "work product": await post(`/issues/${id}/work-products`, { type: "document", provider: "paperclip", title: no.body }); break;
        case "done": await patch({ status: "done" }); break;
        case "done with words": await patch({ status: "done", comment: no.body }); break;
      }
      const goesOn = ["label", "ignored", "no change", "child", "beside", "child pause", "other person", "done"].includes(action);
      const expected = goesOn ? ANSWERED : bothKept;
      await checkPair(family, sp, action.startsWith("done") ? { ...expected, card: null } : expected);
    }, 60_000);

  it("A42v: the task that P had claimed is done, without a word: his agent still answers the approval", async () => {
    const family = await itemFamily();
    const { w, id, person, post } = family;
    const claimed = await family.ok(request(person).post(`/api/companies/${w.companyId}/tasks/claim`).send({ issueId: id })) as { claimToken: string };
    const sp = await nextTurn(w);
    await post(`/issues/${id}/claim/complete`, { claimToken: claimed.claimToken });
    expect((await taskRow(id)).status).toBe("done");
    expect(await approve(sp.http, family.asked.approval.id)).toEqual([200, null]);
  }, 60_000);

  it.each(["cancel", "ancestor", "text", "backlog"])("A42k: no gap between the task change and its activity: %s", async which => {
    // Delay exactly the log insert. At that point either the change is still invisible,
    // or the person's agent must already leave the approval alone.
    await ctx.db.execute(sql.raw(`create function hold_task_update() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(425812); return new; end $$`));
    await ctx.db.execute(sql.raw(`create trigger hold_task_update before insert on activity_log
      for each row when (new.actor_type = 'user' and new.action = 'issue.updated') execute function hold_task_update()`));
    try {
      const { w, id, parent, asked, patch } = await itemFamily();
      const sp = await nextTurn(w);
      const target = which === "ancestor" ? parent : id;
      const { writing, early } = await ctx.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(425812)`);
        const writing = patch(which === "text" ? { description: "Do not ship" } : { status: which === "backlog" ? "backlog" : "cancelled" }, target);
        await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_locks
          where locktype = 'advisory' and objid = 425812 and not granted and database = (select oid from pg_database where datname = current_database())`)).length,
          { timeout: 15_000 }).toBeGreaterThan(0);
        const [row] = await ctx.db.select({ status: issues.status, description: issues.description }).from(issues)
          .where(and(eq(issues.companyId, w.companyId), eq(issues.id, target)));
        const visible = ["cancelled", "backlog"].includes(row!.status) || row?.description === "Do not ship";
        return { writing, early: visible ? await approve(sp.http, asked.approval.id) : null };
      });
      await writing;
      expect(early ?? await approve(sp.http, asked.approval.id), which).toEqual(kept);
      await over(sp.runId);
    } finally {
      await ctx.db.execute(sql.raw("drop trigger hold_task_update on activity_log"));
      await ctx.db.execute(sql.raw("drop function hold_task_update()"));
    }
  }, 90_000);

  it("A42l: a wordless yes returning an ancestor to the agent is a handoff, not an exception", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const parent = await task(w, { ...madeBy(w.P), assigneeUserId: w.P });
    const id = await task(w, { ...madeBy(w.P), parentId: parent });
    const { card: ask, approval } = raising(w);
    const above = await ask(parent);
    const asked = { card: await ask(id), approval: await approval([id]) };
    const sp = await nextTurn(w);
    expect((await acceptCard(app(w.asP), above)).status).toBe(200);
    const [after] = await ctx.db.select({ who: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, w.companyId), eq(issues.id, parent)));
    expect(after?.who).toBe(w.X);
    // The ownership record is checked first; the handoff ends it for good.
    expect(await answersNow(w, sp.http, asked)).toEqual({ card: NOT_THEIRS, approval: NOT_THEIRS });
    await over(sp.runId);
  }, 60_000);

  it("A42m: accepting an archive proposal from elsewhere only puts away the named item", async () => {
    const family = await itemFamily();
    const { w, asked, ok, post } = family;
    const old = new Date(Date.now() - 370 * 86_400_000);
    await ctx.db.update(approvals).set({ createdAt: old, updatedAt: old })
      .where(and(eq(approvals.companyId, w.companyId), eq(approvals.id, asked.approval.id)));
    const issueId = await task(w, madeBy(w.P));
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running",
      invocationSource: "assignment", issueId, startedAt: new Date(), contextSnapshot: { issueId } });
    const x = app({ type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, runId, onBehalfOfUserId: w.P,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] });
    // Opening the Inbox materializes the retention versions the proposal reviews.
    await ok(request(app(w.asP)).get(`/api/companies/${w.companyId}/attention?all=true`));
    const proposal = await ok(request(x).post(`/api/companies/${w.companyId}/decision-archive-proposals`)
      .send({ items: [{ sourceKind: "approval", sourceId: asked.approval.id, reason: "Out of date" }] }));
    const sp = await nextTurn(w);
    await post(`/decisions/${proposal.id}/decide`, { optionId: "archive" });
    await checkPair(family, sp, { card: ANSWERED.card, approval: kept });
  }, 60_000);

  /** The host that a plugin calls, as the server gives it one. */
  const pluginHost = () => buildHostServices(ctx.db, "plugin-record-id", "paperclip.gateway", createPluginEventBus());
  /** Another run of X's, on this task. */
  async function anotherRun(w: World, issueId: string) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running",
      invocationSource: "assignment", issueId, startedAt: new Date(), contextSnapshot: { issueId } });
    return runId;
  }
  /** Fixture: a tool call that waits for a person's yes, as the tool gateway leaves it before it has a card. */
  async function toolRequest(w: World, { issueId, agentId, runId }: { issueId: string; agentId: string; runId: string }) {
    const [invocation] = await ctx.db.insert(toolInvocations).values({ companyId: w.companyId, issueId, runId, agentId, actorType: "agent", actorId: agentId,
      toolName: "send_note", riskLevel: "write", approvalState: "pending", status: "pending" } as never).returning();
    const [asked] = await ctx.db.insert(toolActionRequests).values({ companyId: w.companyId, issueId, invocationId: invocation!.id, status: "pending",
      requestedByAgentId: agentId, canonicalArgumentsHash: "sha256:fixture", canonicalArgumentsSummary: {} } as never).returning();
    return asked!.id;
  }
  /** X, or P's agent in its turn, hands in a Markdown file with the runner's own tool. */
  async function handsInFile(w: World, agentId: string, issueId: string, runId: string) {
    const filename = `draft-${runId}.md`, body = Buffer.from("# Draft");
    writeFileSync(path.join(folder, filename), body);
    await ctx.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
    await ctx.db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, issueId));
    const tools = new PaperclipRunnerToolAuthority(ctx.db, { companyId: w.companyId, agentId, issueId, runId, workspaceRoot: folder, storage } as never);
    try {
      const made = await tools.execute({ tool: "register_deliverable", callId: randomUUID(), arguments: { title: "Draft", idempotencyKey: "draft", filename,
        contentRef: filename, contentType: "text/markdown", byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex") } } as never) as { entityRefs: string[] };
      return made.entityRefs[1]!;
    } finally { tools.close(); }
  }
  type Setup = { family: Family; id: string; above: string; w: World; post: Family["post"]; /** Runs when both have been asked. */ afterwards: (then: () => unknown) => void };

  /** Someone's Stop, P's unless it says otherwise, on a run of X's that is a live turn of the Pi runner. The run goes on until both have been asked. */
  async function pressesStop({ w, afterwards }: Setup, issueId: string, how: { runId?: string; events?: string[]; before?: unknown; who?: unknown; worker?: boolean } = {}) {
    const runId = how.runId ?? await anotherRun(w, issueId);
    await piTurn(w, runId, how.events ?? ["turn.started"], { agentId: w.X, issueId });
    await ctx.db.insert(nativeRunFinalizations).values({ companyId: w.companyId, issueId, runId, phase: "observing" } as never);
    if (how.worker) { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); afterwards(() => vi.unstubAllEnvs()); }
    const presses: Array<Promise<request.Response>> = [];
    afterwards(async () => { await over(runId); for (const press of presses) { const res = await press; expect(res.status, res.text).toBeLessThan(300); } });
    const press = async (who: unknown) => {
      let answered = false;
      presses.push(request(app(who)).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(res => { answered = true; return res; }));
      const marked = async () => Object.keys((await ctx.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.result ?? {})
        .some(key => key.startsWith("personStop"));
      await expect.poll(async () => answered || (how.worker && await marked()), { timeout: 20_000 }).toBe(true);
    };
    if (how.before) await press(how.before);
    return () => press(how.who ?? w.asP);
  }
  /** Fixture: the item's task, or another one, is a conversation in a connected chat, where P is known. */
  async function connectedChat(w: World, provider: "slack" | "telegram", issueId: string) {
    const { companyId } = w, tag = randomUUID().slice(0, 8);
    const [application] = await ctx.db.insert(toolApplications).values({ companyId, name: `Chat ${tag}`, type: "rest_api" }).returning();
    const [connection] = await ctx.db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: `Chat ${tag}`, uid: `chat-${tag}`, connectionPurpose: "channel", transport: "chat_sdk" }).returning();
    const [endpoint] = await ctx.db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, assignedAgentId: w.X, provider, publicId: `pub-${tag}`, providerAccountId: "T1",
      status: "active", allowDirectMessages: true }).returning();
    const [conversation] = await ctx.db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId, externalConversationId: tag, externalThreadId: `${provider}:${tag}`,
      externalLabel: "Pat", isDirectMessage: true, state: "active" }).returning();
    const [principal] = await ctx.db.insert(chatExternalPrincipals).values({ companyId, provider, providerAccountId: "T1", externalId: `U${tag}` }).returning();
    await ctx.db.insert(chatIdentityLinks).values({ companyId, endpointId: endpoint!.id, principalId: principal!.id, paperclipUserId: w.P, status: "linked", confirmedAt: new Date() });
    return { endpoint: endpoint!, conversation: conversation!, principal: principal! };
  }
  /** P's press of Stop on X's session in Slack, as the webhook saves it, and the server's own handling of it. */
  async function slackSession(w: World, issueId: string) {
    const { endpoint, conversation, principal } = await connectedChat(w, "slack", issueId);
    const handle = () => chatChannelService(ctx.db, { heartbeat: heartbeatService(ctx.db) }).processPendingSlackSessionStops();
    const press = async (target: { id: string; kind: "run" | "wakeup" }) => {
      const now = new Date();
      await ctx.db.insert(chatActions).values({ companyId: w.companyId, endpointId: endpoint.id, conversationId: conversation.id, principalId: principal.id, kind: "slack_session_stop",
        providerActionId: `slack_session_stop:${randomUUID()}`, status: "received", payload: { version: 1, assignedAgentId: w.X, eventTimestamp: String(now.getTime() / 1000), issueId,
          occurredAt: now.toISOString(), sessionGeneration: conversation.sessionGeneration, target, threadId: conversation.externalThreadId, userId: principal.externalId } });
      await handle();
    };
    return { handle, press };
  }
  /** Until the step is over, the database does not save this run as cancelled, so the server can't end it. */
  async function cannotBeEnded({ afterwards }: Setup, runId: string) {
    const name = `not_ended_${randomUUID().replaceAll("-", "")}`;
    await ctx.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin raise exception 'made-up fault: the run is not saved'; end $$`));
    await ctx.db.execute(sql.raw(`create trigger ${name} before update on heartbeat_runs for each row
      when (new.id = '${runId}' and new.status = 'cancelled') execute function ${name}()`));
    afterwards(() => ctx.db.execute(sql.raw(`drop trigger ${name} on heartbeat_runs; drop function ${name}()`)));
  }
  /** P presses Stop on X's session in Slack. */
  async function slackStop(w: World, issueId: string, runId: string, ends = true) {
    const { press } = await slackSession(w, issueId);
    await ctx.db.update(issues).set({ executionRunId: runId, assigneeAgentId: w.X }).where(eq(issues.id, issueId));
    return async () => {
      await press({ id: runId, kind: "run" });
      expect([await activityFor(w, "chat.stop_requested"), await activityFor(w, "chat.slack_session_stopped")].map(rows => rows.map(row => row.actorId))).toEqual([[w.P], ends ? [w.P] : []]);
      expect((await runOf(runId))?.status).toBe(ends ? "cancelled" : "running");
    };
  }
  /** The same on work that the server has taken up and has no run for yet, and once more when the run is there. */
  async function slackStopOfNewWork(w: World, issueId: string) {
    const { press, handle } = await slackSession(w, issueId);
    await ctx.db.update(issues).set({ executionRunId: null, assigneeAgentId: w.X }).where(eq(issues.id, issueId));
    // Fixture: the wake as the queue leaves it between taking it up and saving its run.
    const [wake] = await ctx.db.insert(agentWakeupRequests).values({ companyId: w.companyId, agentId: w.X, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "claimed", payload: { issueId }, requestedAt: new Date(Date.now() - 1_000) }).returning();
    return {
      press: () => press({ id: wake!.id, kind: "wakeup" }),
      theRunIsThere: async () => {
        const runId = await anotherRun(w, issueId);
        await ctx.db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id }).where(eq(heartbeatRuns.id, runId));
        await ctx.db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wake!.id));
        await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
        // Its next try is due.
        await ctx.db.update(chatActions).set({ result: sql`${chatActions.result} || jsonb_build_object('retryAt', ${new Date(Date.now() - 1_000).toISOString()}::text)` }).where(eq(chatActions.companyId, w.companyId));
        await handle();
        return runId;
      },
      entries: async () => (await ctx.db.select({ action: activityLog.action, who: activityLog.actorId, details: activityLog.details }).from(activityLog)
        .where(and(eq(activityLog.companyId, w.companyId), eq(activityLog.entityType, "chat_action"))).orderBy(activityLog.createdAt))
        .map(({ action, who, details }) => [action, who, details?.issueId, details?.runId ?? null]),
    };
  }
  /** P writes /stop in a connected chat. */
  async function writesStop(w: World, issueId: string) {
    const { endpoint, conversation, principal } = await connectedChat(w, "telegram", issueId);
    const { lockCurrentPrincipalAuthorization } = createChatInboundAuthority(ctx.db, {} as never);
    return async () => {
      const stopped = await stopActiveConversationWork(ctx.db, { endpoint, conversationId: conversation.id, issueId, principalId: principal.id, lockCurrentPrincipalAuthorization, heartbeat: heartbeatService(ctx.db) });
      expect(stopped).toMatchObject({ authorized: true, stoppedRuns: 1 });
    };
  }

  it.each<[string, (s: Setup) => Promise<() => Promise<unknown>>]>([
    ["sets a budget that stops the agent that asked", async ({ w, post }) => {
      await post(`/companies/${w.companyId}/cost-events`, { agentId: w.X, provider: "test", model: "test-model", costCents: 500, occurredAt: new Date().toISOString() });
      return async () => {
        await post(`/companies/${w.companyId}/budgets/policies`, { scopeType: "agent", scopeId: w.X, amount: 1, windowKind: "calendar_month_utc" });
        expect((await ctx.db.select({ why: agents.pauseReason }).from(agents).where(eq(agents.id, w.X)))[0]).toEqual({ why: "budget" });
      };
    }],
    ["sets a budget that stops the task's project", async ({ w, id, post }) => {
      const [{ projectId } = { projectId: null }] = await ctx.db.select({ projectId: issues.projectId }).from(issues).where(eq(issues.id, id));
      await post(`/companies/${w.companyId}/cost-events`, { agentId: w.X, issueId: id, projectId, provider: "test", model: "test-model", costCents: 500, occurredAt: new Date().toISOString() });
      return async () => {
        await post(`/companies/${w.companyId}/budgets/policies`, { scopeType: "project", scopeId: projectId, amount: 1, windowKind: "lifetime" });
        expect((await ctx.db.select({ why: projects.pauseReason }).from(projects).where(eq(projects.id, projectId!)))[0]).toEqual({ why: "budget" });
      };
    }],
    ["keeps the agent that asked paused on its budget's card", async ({ w, post }) => {
      await post(`/companies/${w.companyId}/cost-events`, { agentId: w.X, provider: "test", model: "test-model", costCents: 500, occurredAt: new Date().toISOString() });
      await post(`/companies/${w.companyId}/budgets/policies`, { scopeType: "agent", scopeId: w.X, amount: 1, windowKind: "calendar_month_utc" });
      const [open] = await ctx.db.select({ id: budgetIncidents.id }).from(budgetIncidents).where(and(eq(budgetIncidents.companyId, w.companyId), eq(budgetIncidents.scopeId, w.X)));
      return () => post(`/companies/${w.companyId}/budget-incidents/${open!.id}/resolve`, { action: "keep_paused" });
    }],
    ["takes the agent that asked off the task in the Share sheet", async ({ family, id, w }) => async () => { await takesOff(family, id, w.X); }],
    ["takes it off the task above in the Share sheet", async ({ family, above, w }) => async () => { await takesOff(family, above, w.X); }],
    ["adds somebody to the task in the Share sheet", async ({ id, w, post }) => () => post(`/issues/${id}/access-grants`, { subjectType: "user", subjectId: w.K })],
    ["takes the agent that asked out of the task's private project", async ({ family, id, w }) => {
      const [{ projectId } = { projectId: null }] = await ctx.db.select({ projectId: issues.projectId }).from(issues).where(eq(issues.id, id));
      const members = await family.ok(request(family.person).get(`/api/projects/${projectId}/access-members`)) as Array<{ id: string; subjectId: string }>;
      return () => family.ok(request(family.person).delete(`/api/projects/${projectId}/access-members/${members.find(({ subjectId }) => subjectId === w.X)!.id}`));
    }],
    ["declines a permission prompt of another run on the task", async ({ w, id, family }) => {
      const runId = await anotherRun(w, id);
      await liveSession(w, w.X, id, runId);
      await sessionEvent(w, w.X, runId, "runtime_request.created",
        { request: { requestId: "allow-1", requestKind: "command_approval", turnId: "turn-1", status: "pending", command: "ship the draft" } });
      return () => family.ok(request(app({ ...w.asP, isInstanceAdmin: true })).post(`/api/heartbeat-runs/${runId}/runtime-requests/allow-1/resolve`)
        .send({ resolution: { action: "decline" } }));
    }],
    ["declines a tool request on the task that has no card", async ({ w, id, post }) => {
      const requestId = await toolRequest(w, { issueId: id, agentId: w.X, runId: await anotherRun(w, id) });
      return () => post(`/tool-gateway/action-requests/${requestId}/decline`, { companyId: w.companyId, reason: "Do not send it" });
    }],
    ["stops another run on the task above", async ({ w, above, post }) => {
      const runId = await anotherRun(w, above);
      return () => post(`/heartbeat-runs/${runId}/cancel`);
    }],
    ["stops the run that asked, a live turn on another task", setup => pressesStop(setup, setup.w.work, { runId: setup.w.xRun })],
    ["stops a live turn on the task above", setup => pressesStop(setup, setup.above)],
    ["stops a run on the task before its first turn", setup => pressesStop(setup, setup.id, { events: [] })],
    ["stops a run on the task when its turn is just over", setup => pressesStop(setup, setup.id, { events: ["turn.started", "turn.completed"] })],
    ["stops a live turn that a worker of its own runs", setup => pressesStop(setup, setup.id, { worker: true })],
    ["stops a live turn that another member has stopped already", setup => pressesStop(setup, setup.id, { before: { ...setup.w.asK, isInstanceAdmin: true } })],
    ["stops a run on the task that has ended already", async ({ w, id, post }) => {
      const runId = await anotherRun(w, id);
      await over(runId);
      return () => post(`/heartbeat-runs/${runId}/cancel`);
    }],
    ["presses Stop on the task's session in Slack", async ({ w, id }) => slackStop(w, id, await anotherRun(w, id))],
    ["presses Stop in Slack while the run can't be ended yet", async setup => {
      const { w, id } = setup, runId = await anotherRun(w, id);
      await cannotBeEnded(setup, runId);
      return slackStop(w, id, runId, false);
    }],
    ["presses Stop in Slack on the run that asked, on another task", ({ w }) => slackStop(w, w.work, w.xRun)],
    ["presses Stop in Slack on work that has just been taken up", async ({ w, id }) => (await slackStopOfNewWork(w, id)).press],
    ["writes /stop in the connected chat of the task", async ({ w, id }) => { await anotherRun(w, id); return writesStop(w, id); }],
    ["writes /stop in the connected chat of the run that asked", ({ w }) => writesStop(w, w.work)],
    ["pauses the goal of an agent's session on the task", async ({ w, id, post }) => {
      await ctx.db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).where(eq(agents.id, w.X));
      const binding = { companyId: w.companyId, issueId: id, agentId: w.X, adapterType: "paperclip_runner" }, sourceRunId = await anotherRun(w, id);
      await applyRunnerGoalPrpEvent(ctx.db, binding, { eventType: "session.capabilities.updated", sourceRunId, sourceSeq: 1, payload: { sessionGoals: { availability: "available",
        actions: ["set", "pause", "resume", "clear"], autonomousUpdates: true, persistentAcrossResume: true, maxObjectiveChars: 4_000, tokenBudgetControl: true, usageReporting: true } } });
      await applyRunnerGoalPrpEvent(ctx.db, binding, { eventType: "session.goal.updated", sourceRunId, sourceSeq: 2, payload: goal("active") });
      await over(sourceRunId);
      const { revision } = await (await request(app(w.asP)).get(`/api/issues/${id}/runner-goal`)).body as { revision: number };
      return async () => {
        await post(`/issues/${id}/runner-goal/actions`, { requestId: "pause-1", agentId: w.X, expectedRevision: revision, action: "pause" });
        const said = await activityFor(w, "issue.session_goal_changed");
        expect(said.map(row => [row.actorId, row.entityId, row.details])).toEqual([[w.P, id, { action: "pause", sessionAgentId: w.X }]]);
      };
    }],
    ["rejects a secret that a run on the task had proposed", async ({ w, id, post }) => {
      const [proposed] = await ctx.db.insert(companySecretProposals).values({ companyId: w.companyId, kind: "secret", status: "pending", proposedName: "Mail key", proposedKey: "mail-key",
        justification: "To send the note", proposedByAgentId: w.X, originRunId: await anotherRun(w, id), expiresAt: new Date(Date.now() + 86_400_000) } as never).returning();
      return () => post(`/companies/${w.companyId}/secret-proposals/${proposed!.id}/reject`, { reason: "Not this one" });
    }],
    ["plans a comment on the task", async ({ w, id, family }) => {
      const identifier = `OT-${Date.now()}`;
      await ctx.db.update(issues).set({ identifier }).where(eq(issues.id, id));
      return () => family.ok(request(family.person).post(`/api/companies/${w.companyId}/schedules`).send({ target: identifier, message: "Do not ship", in: "2h" }));
    }],
    ["cancels a comment that they had planned on the task", async ({ w, id, family }) => {
      const identifier = `OT-${Date.now()}`;
      await ctx.db.update(issues).set({ identifier }).where(eq(issues.id, id));
      const schedules = `/api/companies/${w.companyId}/schedules`;
      const planned = await family.ok(request(family.person).post(schedules).send({ target: identifier, message: "Ship it tomorrow", in: "2h" })) as { id: string };
      return () => family.ok(request(family.person).delete(`${schedules}/${planned.id}`));
    }],
    ["writes into the task's text through a plugin that names them", async ({ w, id }) => () =>
      pluginHost().issues.update({ issueId: id, companyId: w.companyId, patch: { description: "Do not ship", actorUserId: w.P } } as never)],
    // Fixture: a kind of entry that no build writes yet. It names the task only in its details.
    ["does something that only a later build can do", async ({ w, id }) => () => ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P,
      action: "scorecard.lowered", entityType: "scorecard", entityId: randomUUID(), details: { about: [{ taskIds: [id] }] } })],
  ])("A42s: a No counts however the server logs it: after his message the person %s", async (name, prepare) => {
    // A plugin may not write into a private task.
    // An open family too where a chat, a schedule or another member has to reach the task.
    const family = await (/plugin|member|chat|Slack|plans a comment|planned/.test(name) ? itemFamily() : sharedFamily());
    const { w, id, parent: above, post } = family;
    const then: Array<() => unknown> = [];
    const act = await prepare({ family, w, id, above, post, afterwards: step => { then.push(step); } });
    const sp = await nextTurn(w);
    try {
      await act();
      await checkPair(family, sp);
    } finally { for (const step of then) await step(); }
  }, 90_000);

  it("A42w: one press of Stop in Slack is entered once, also when the server needs a second try to reach the run", async () => {
    const w = await world();
    const issueId = await task(w);
    const { press, theRunIsThere, entries } = await slackStopOfNewWork(w, issueId);
    await press();
    expect(await entries()).toEqual([["chat.stop_requested", w.P, issueId, null]]);
    const runId = await theRunIsThere();
    expect((await ctx.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toEqual({ status: "cancelled" });
    expect(await entries()).toEqual([["chat.stop_requested", w.P, issueId, null], ["chat.slack_session_stopped", w.P, issueId, runId]]);
  }, 60_000);

  it("A42x: when P cancels a comment that he had planned on a task he can't see any more, the entry names neither the task nor its number", async () => {
    const w = await world();
    const ok = async (call: request.Test) => { const res = await call; expect(res.status, res.text).toBeLessThan(300); return res.body; };
    const schedules = `/api/companies/${w.companyId}/schedules`;
    const { id } = await ok(request(app(w.asK)).post(`/api/companies/${w.companyId}/issues`).send({ title: "Launch step", visibility: "private", status: "todo" })) as { id: string };
    const grant = await ok(request(app(w.asK)).post(`/api/issues/${id}/access-grants`).send({ subjectType: "user", subjectId: w.P })) as { id: string };
    const entries: unknown[] = [];
    for (const hidden of [false, true]) {
      const planned = await ok(request(app(w.asP)).post(schedules).send({ target: id, message: "Ship it tomorrow", in: "2h" })) as { id: string };
      if (hidden) await ok(request(app(w.asK)).post(`/api/issues/${id}/access-grants/${grant.id}/revoke`).send({}));
      expect((await request(app(w.asP)).get(`/api/issues/${id}`)).status).toBe(hidden ? 404 : 200);
      await ok(request(app(w.asP)).delete(`${schedules}/${planned.id}`));
      entries.push((await activityFor(w, "schedule.cancelled")).find(row => row.entityId === planned.id)!.details);
    }
    expect(entries).toEqual([{ target: expect.any(String), issueId: id }, {}]);
  }, 60_000);

  it("A42u: the activity shows one line for one press of Stop: the press, or that it cancelled the run", async () => {
    const lines: Record<string, unknown> = {};
    for (const live of [true, false]) {
      const w = await world();
      const issueId = await task(w), runId = await anotherRun(w, issueId);
      if (live) await piTurn(w, runId, ["turn.started"], { agentId: w.X, issueId });
      const pressed = await request(app(w.asP)).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
      expect(pressed.status, pressed.text).toBeLessThan(300);
      const feed = await request(routeApp(ctx.db, w.asP as never, activityRoutes as never)).get(`/api/companies/${w.companyId}/activity`);
      expect(feed.status, feed.text).toBe(200);
      lines[live ? "only the turn ends" : "the run is cancelled"] = (feed.body as Array<Record<string, unknown>>).filter(row => row.entityId === runId)
        .map(row => [row.action, row.actorId === w.P, (row.details as Record<string, unknown>).agentId === w.X]);
      expect((await activityFor(w, "heartbeat.stop_requested")).map(row => [row.actorId, row.entityId, row.details])).toEqual([[w.P, runId, { agentId: w.X }]]);
      await over(runId);
    }
    expect(lines).toEqual({ "only the turn ends": [["heartbeat.stop_requested", true, true]], "the run is cancelled": [["heartbeat.cancelled", true, true]] });
  }, 60_000);

  async function takesOff({ person, ok, post }: Pick<Family, "person" | "ok" | "post">, issueId: string, agentId: string) {
    const grants = await ok(request(person).get(`/api/issues/${issueId}/access-grants`)) as Array<{ id: string; issueId: string; subjectId: string; revokedAt: string | null }>;
    const grant = grants.find(row => row.subjectId === agentId && row.issueId === issueId && !row.revokedAt && !row.id.includes(":"));
    await post(`/issues/${issueId}/access-grants/${grant!.id}/revoke`);
  }

  it.each<[string, (s: Setup) => Promise<() => Promise<unknown>>]>([
    // They only look.
    ["opens a Markdown file of the agent that asked, on the task", async ({ w, id, post }) => {
      const file = await handsInFile(w, w.X, id, await anotherRun(w, id));
      return async () => { expect((await post(`/issues/${id}/work-products/${file}/review-document`)).key).toEqual(expect.any(String)); };
    }],
    ["looks at the trace of the run that asked", async ({ w, family }) => () =>
      family.ok(request(app({ ...w.asP, isInstanceAdmin: true })).get(`/api/heartbeat-runs/${w.xRun}/provider-trace`))],
    // Fixture: the entry that an open browser panel writes when it fits itself. The browser itself runs in an outside cloud.
    ["has a browser panel open that fits itself", async ({ w, id }) => () => ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P,
      action: "browser.resized", entityType: "issue", entityId: id, details: { browserSessionId: randomUUID(), width: 1280, height: 720 } })],
    // Fixture too: what the open panel says about once a minute while it is in view.
    ["watches in an open browser panel", async ({ w, id }) => () => ctx.db.insert(activityLog).values({ companyId: w.companyId, actorType: "user", actorId: w.P,
      action: "browser.viewing", entityType: "issue", entityId: id, details: { browserSessionId: randomUUID() } })],
    ["gives the task another priority through a plugin that names them", async ({ w, id }) => () =>
      pluginHost().issues.update({ issueId: id, companyId: w.companyId, patch: { priority: "low", actorUserId: w.P } } as never)],
    // What they do is about something else, although the entry names the task above it, or the agent that asked.
    ["takes the agent that asked off another task", async ({ w, family, post }) => {
      const { id: other } = await post(`/companies/${w.companyId}/issues`, { title: "Something else", visibility: "private", assigneeAgentId: w.X, status: "todo" }) as { id: string };
      return () => takesOff(family, other, w.X);
    }],
    ["makes a task below it, for the agent that asked", async ({ w, id, post }) => () => post(`/companies/${w.companyId}/issues`, { title: "Buy the paper", parentId: id, assigneeAgentId: w.X, status: "backlog" })],
    ["makes one below it with the command line's own call", async ({ w, id, post }) => () => post(`/issues/${id}/children`, { title: "Buy the ink", assigneeAgentId: w.X, status: "backlog" })],
    ["stops a run of the agent that asked on another task", async ({ w, post }) => {
      const runId = await anotherRun(w, await task(w));
      return () => post(`/heartbeat-runs/${runId}/cancel`);
    }],
    ["stops a live turn of the agent that asked on another task", async setup => pressesStop(setup, await task(setup.w))],
    ["leaves it, and another member stops a live turn on the task", setup => pressesStop(setup, setup.id, { who: { ...setup.w.asK, isInstanceAdmin: true } })],
    ["writes /stop in a connected chat of the agent that asked, on another task", async ({ w }) => { const other = await task(w); await anotherRun(w, other); return writesStop(w, other); }],
    ["plans a comment on another task", async ({ w, family }) => { const other = await task(w, madeBy(w.P));
      return () => family.ok(request(family.person).post(`/api/companies/${w.companyId}/schedules`).send({ target: other, message: "Do not ship", in: "2h" })); }],
    ["rejects an approval of the same agent on another task", async ({ w, family, post }) => {
      const other = await family.raise.approval([await task(w, madeBy(w.P))]);
      return () => post(`/approvals/${other.id}/reject`, { decisionNote: "Not this one" });
    }],
    ["puts another approval on the same task off in the Inbox", async ({ w, id, family, post }) => {
      const other = await family.raise.approval([id], { title: "Another order" });
      return async () => {
        await post(`/companies/${w.companyId}/attention/approval/${other.id}/close`, { mode: "archive", reason: "Later" });
        await post(`/companies/${w.companyId}/inbox-dismissals`, { itemKey: `attention:approval:${other.id}` });
      };
    }],
    ["sets a budget for another agent", async ({ w, post }) => () =>
      post(`/companies/${w.companyId}/budgets/policies`, { scopeType: "agent", scopeId: w.W, amount: 100, windowKind: "calendar_month_utc" })],
    ["leaves it, and another member sets a budget for the agent that asked", async ({ w, family }) => () =>
      family.ok(request(app({ ...w.asK, isInstanceAdmin: true })).post(`/api/companies/${w.companyId}/budgets/policies`).send({ scopeType: "agent", scopeId: w.X, amount: 100, windowKind: "calendar_month_utc" }))],
  ])("A42t: what is no word about the item leaves it to his agent: after his message the person %s", async (name, prepare) => {
    const family = await (/plugin|member stops|chat|plans a comment/.test(name) ? itemFamily() : sharedFamily());
    const { w, id, parent: above, post } = family;
    const then: Array<() => unknown> = [];
    const act = await prepare({ family, w, id, above, post, afterwards: step => { then.push(step); } });
    const sp = await nextTurn(w);
    try {
      await act();
      await checkPair(family, sp, ANSWERED);
    } finally { for (const step of then) await step(); }
  }, 90_000);

  it("A42n: even a new kind of act counts on the second linked task, not across companies", async () => {
    const family = await itemFamily();
    const { w, id, raise, asked } = family;
    const second = await task(w, madeBy(w.P));
    asked.approval = await raise.approval([id, second]);
    const sp = await nextTurn(w);
    const other = await world();
    await ctx.db.insert(activityLog).values([{ companyId: w.companyId, entityId: second }, { companyId: other.companyId, entityId: id }]
      .map(row => ({ ...row, actorType: "user", actorId: w.P, entityType: "issue", action: "issue.thread_interaction_recalled" })));
    await checkPair(family, sp, { card: ANSWERED.card, approval: kept });
  }, 60_000);

  it("A42o: every new activity that can name an item, a task, an agent, a run or a project needs a classification", async () => {
    // Check the writers, not the strings the reader happens to know: also a name that comes from a condition, a constant or a helper.
    const { names: found, unread } = await activityNames(path.resolve(import.meta.dirname, ".."));
    // Review ledger only, not the exception list. A new name, even in a familiar
    // family, needs review: does it only look, does it belong to one item of the Inbox, or does it count, as it will
    // when nothing is done? Some actions only have system or agent writers today.
    const reviewed = [
      // Read, sort or label.
      "audit.exported", "mcp.event_subscribed", "mcp.event_unsubscribed", "sidebar_preferences.project_order_updated",
      "dot.attachment_read", "issue.attachment.read", "issue.break_glass_read", "issue.file_resource_availability",
      "issue.file_resource_availability_denied", "issue.file_resource_content_denied", "issue.file_resource_content_read",
      "issue.file_resource_download", "issue.file_resource_download_denied", "issue.file_resource_list",
      "issue.file_resource_list_denied", "issue.file_resource_resolve", "issue.file_resource_resolve_denied",
      "issue.kv_labels_updated", "issue.read_marked", "issue.read_unmarked", "issue.tree_control_previewed",
      // Inspect the change or the answer.
      "approval.approved", "issue.completed", "issue.feedback_vote_saved", "issue.thread_interaction_accepted", "issue.updated",
      // Item or Inbox: check the source or linked tasks.
      "decision_training.created", "decision_training.read",
      "approval.${outcome}", "approval.cancelled", "approval.comment_added", "approval.created", "approval.rejected",
      "approval.requester_wakeup_failed", "approval.requester_wakeup_queued", "approval.resubmitted",
      "approval.review_path_wakeup_failed", "approval.review_path_wakeup_queued", "approval.revision_requested",
      "attention.claimed", "attention.closed", "attention.prioritization_reset", "attention.prioritization_scored",
      "attention.transferred", "decision.cancelled", "decision.created", "decision.decided", "decision.dismissed",
      "decision.effect_${status}", "decision.expired", "decision.recovery_failed", "decision_queue.created",
      "decision_queue.seeded", "decision_queue.updated", "decision_queue_item.added", "decision_queue_item.removed",
      "decision_queue_item.seeded", "decision_retention.archived", "decision_retention.auto_archived",
      "decision_retention.keep_updated", "decision_retention.revived", "decision_triage.updated", "inbox.agent_policy_updated",
      "inbox.dismissed", "inbox.read_by_agent", "inbox.read_by_agent_denied", "inbox.restored", "inbox.snoozed",
      // Other task activity keeps the item with the person.
      "issue.accepted_plan_decomposition_updated", "issue.admin_force_release", "issue.antigravity_swarm_started",
      "issue.approval_linked", "issue.approval_unlinked", "issue.approvers_updated", "issue.assigned",
      "issue.assignment_wakeup_requested", "issue.attachment_added", "issue.attachment_removed",
      "issue.attribution_spoof_rejected", "issue.attribution_spoof_stripped", "issue.automation_conversation_started",
      "issue.blocker_stalled_wake", "issue.blockers_resolved_wake_emitted", "issue.blockers_updated", "issue.cancelled",
      "issue.checked_out", "issue.checkout_lock_adopted", "issue.child_created", "issue.child_deleted",
      "issue.claim_failed_requeued", "issue.claim_poison_blocked", "issue.claim_released", "issue.claimed",
      "issue.comment.created", "issue.comment_added", "issue.comment_cancelled", "issue.comment_deleted",
      "issue.connection_content_deleted", "issue.connection_content_deletion_incomplete", "issue.connection_intent_connected",
      "issue.connection_intent_declined", "issue.context_compaction_requested", "issue.continued_from_saved_work",
      "issue.conversation_opened", "issue.conversation_session_started", "issue.created", "issue.deleted",
      "issue.dependencies_changed", "issue.disposition_repair_escalated", "issue.disposition_repair_fingerprint_reset",
      "issue.disposition_repair_resolved", "issue.disposition_repair_scheduled", "issue.document_annotation_comment_added",
      "issue.document_annotation_comment_reaction_added", "issue.document_annotation_comment_reaction_removed",
      "issue.document_annotation_remapped", "issue.document_annotation_thread_created",
      "issue.document_annotation_thread_reopened", "issue.document_annotation_thread_resolved", "issue.document_created",
      "issue.document_deleted", "issue.document_locked", "issue.document_restored", "issue.document_unlocked",
      "issue.document_updated", "issue.document_upserted", "issue.execution_recovery_handed_off",
      "issue.execution_recovery_settled", "issue.execution_waiting", "issue.fresh_workspace_selected", "issue.handed_off",
      "issue.inbox_archived", "issue.inbox_unarchived", "issue.interaction.withdrawn", "issue.interaction_cancelled",
      "issue.legacy_workspace_rehomed", "issue.low_trust_output_promoted", "issue.mcp_app_context_updated",
      "issue.mcp_app_message_sent", "issue.monitor_cleared", "issue.monitor_deferred", "issue.monitor_dispatch_failed",
      "issue.monitor_escalated_to_board", "issue.monitor_exhausted", "issue.monitor_recovery_issue_created",
      "issue.monitor_recovery_wake_queued", "issue.monitor_scheduled", "issue.monitor_skipped", "issue.monitor_triggered",
      "issue.native_controller_stop_confirmed", "issue.native_workspace_source_retained",
      "issue.observed_workspace_preservation_pinned", "issue.observed_workspace_stop_verified",
      "issue.ownership_owner_gone_confirmed", "issue.provider_limit_retry_settled", "issue.question_response_delivered",
      "issue.question_response_delivery_failed", "issue.question_response_reserved", "issue.queued_comment_discarded", "issue.queued_comment_edited",
      "issue.queued_comment_steer_requested", "issue.queued_comment_steered", "issue.queued_comments_interrupted",
      "issue.queued_comments_reordered", "issue.reassigned", "issue.recovery_action_created", "issue.recovery_action_resolved",
      "issue.recovery_generation_replaced", "issue.relations.updated", "issue.released", "issue.reopened",
      "issue.reopened_for_resume", "issue.response_publication_failed", "issue.retry_continued_from_saved_work",
      "issue.retry_inputs_restored", "issue.retry_requested", "issue.retry_workspace_reused",
      "issue.review_path_recovery_exhausted", "issue.review_path_recovery_queued", "issue.review_resumed",
      "issue.reviewers_updated", "issue.run_stop_confirmed", "issue.saved_result_finalization_resumed",
      "issue.scheduled_retry_retry_now", "issue.session_goal_changed", "issue.stale_lock_cleared", "issue.stalled_review_decided",
      "issue.status_decision_recorded", "issue.successful_run_handoff_escalated", "issue.successful_run_handoff_required",
      "issue.successful_run_handoff_resolved", "issue.task_watchdog_fingerprint_reviewed",
      "issue.task_watchdog_followups_serialized", "issue.task_watchdog_triggered", "issue.thread_interaction_${expected}",
      "issue.thread_interaction_answered", "issue.thread_interaction_cancelled", "issue.thread_interaction_created",
      "issue.thread_interaction_decision_submitted", "issue.thread_interaction_dismissed", "issue.thread_interaction_expired",
      "issue.thread_interaction_item_verdicts_submitted", "issue.thread_interaction_rejected",
      "issue.thread_interaction_resolved", "issue.thread_interaction_skipped", "issue.thread_interaction_updated",
      "issue.thread_interaction_withdrawn", "issue.tree_cancel_status_updated", "issue.tree_hold_created",
      "issue.tree_hold_released", "issue.tree_hold_run_interrupt_failed", "issue.tree_hold_run_interrupted",
      "issue.tree_hold_wakeup_deferred", "issue.tree_restore_status_updated", "issue.tree_restore_wakeup_requested",
      "issue.tree_resume_wake_failed", "issue.unassigned", "issue.watchdog_created", "issue.watchdog_removed",
      "issue.watchdog_updated", "issue.work_product_created", "issue.work_product_deleted", "issue.work_product_updated",
      "issue.workspace.selection_requested", "issue.workspace_export_retry_requested", "issue.workspace_owner_stop_confirmed",
      "issue.workspace_owner_stop_verified", "issue.workspace_preflight_blocked", "issue.workspace_reconstruction_authorized",
      "issue.workspace_recovered", "issue.workspace_recovery_continued_from_last_saved", "issue.workspace_recovery_rearmed",
      "issue.workspace_recovery_requested", "issue.workspace_recovery_required", "issue.workspace_writer_released_continued",
      // Other entities: check scope (including the requester and its run).
      "accounting.retry_requested", "agent.approved", "agent.avatar_updated", "agent.budget_hold_released",
      "agent.commentary_submitted", "agent.computer_file_uploaded", "agent.config_rolled_back", "agent.created",
      "agent.deleted", "agent.environment_moved", "agent.error_cleared", "agent.files_updated", "agent.hire_created",
      "agent.identity.created", "agent.inbox_read_grant_dropped_on_reactivation",
      "agent.inbox_read_grant_retired_on_restriction_lift", "agent.instance_secret.removed", "agent.instance_secret.saved",
      "agent.instruction_write_attempted", "agent.instructions_bundle_updated", "agent.instructions_file_deleted",
      "agent.instructions_file_updated", "agent.instructions_path_updated", "agent.interaction_permissions_updated",
      "agent.key_created", "agent.key_revoked", "agent.lifecycle_lease_reconciled", "agent.lifecycle_retried", "agent.paused",
      "agent.permission_grant_updated", "agent.permissions_updated", "agent.project_access_added", "agent.resumed",
      "agent.runner_qualification_tested", "agent.runtime_session_reset", "agent.skills_synced", "agent.status_reconciled",
      "agent.terminated", "agent.updated", "agent.updated_from_join_replay", "agent_api_key.created",
      "auth.agent_jwt_run_header_mismatch", "browser.resized", "budget.cancelled_work_continued",
      "budget.cancelled_work_not_continued", "built_in_agent.duplicate_resolved", "built_in_agent.provisioned",
      "channel.post_created", "chat.failed_run_retry_requested", "chat_github.published", "company.import_inbox_read_dropped",
      "company.skill_test_harness_issue_cleaned_up", "cost.accounting_closure_timed_out", "cost.late_usage_posted",
      "dot.assignment_fenced", "dot.authority_fence_acknowledged", "dot.binding_revoked", "dot.event_test_completed",
      "dot.event_test_requested", "dot.intake_created", "dot.paired", "dot.pairing_created",
      "environment.lease_replacement_requested", "external_object.refresh_requested", "grok.delivery_retry_requested",
      "grok.paperclip_work_stopped", "grok.recovery_inspected", "grok.routine_configured", "grok.wake_acknowledged",
      "grok.wake_verified", "grok.workspace_obligation_inspected", "heartbeat.cancel_failed", "heartbeat.cancelled",
      "heartbeat.invoked", "heartbeat.output_stale_source_resolved", "heartbeat.stop_requested", "heartbeat.runtime_request_resolution_queued",
      "heartbeat.watchdog_decision_recorded", "heartbeat.watchdog_snoozed", "hire_hook.error", "hire_hook.failed",
      "hire_hook.succeeded", "invite.inbox_read_grant_dropped", "kept_task_blocked", "muse.background_reply_verified",
      "muse.binding_revoked", "muse.detector_cleanup_attested", "muse.detector_removal_reported",
      "muse.detector_removal_requested", "muse.oauth_code_exchange_succeeded", "muse.paired", "muse.pairing_created",
      "muse.qualification_started", "muse.readiness_challenge_created", "muse.worker_quiescence_reported",
      "muse.worker_stop_attested", "native.cancellation_dispatch_acknowledged", "native.cancellation_intent_recorded",
      "native.controller_containment_recorded", "native.failed_run_owner_released",
      "native.retired_attach_publication_verified", "native.runner_port_holder_retired", "native.startup_cleanup_requested",
      "native_controller_source_evidence_preserved", "native_harness_backup_preserved",
      "native_harness_backup_source_gone_recorded", "native_harness_filesystem_independence_verified",
      "native_runtime_skill_assets_preserved", "plugin.managed_agent.created", "plugin.managed_agent.pause_reason_backfilled",
      "plugin.managed_agent.relinked", "plugin.managed_agent.reset", "project.access_member_added",
      "project.access_member_removed", "project.created", "project.deleted", "project.git_authorization_revoked",
      "project.git_authorized", "project.instance_secret.removed", "project.instance_secret.saved",
      "project.repositories_updated", "project.skills_import_requested", "project.updated", "project.workspace_created",
      "project.workspace_deleted", "project.workspace_runtime_${action}", "project.workspace_updated",
      "provider_trace.capture_requested", "provider_trace.deleted", "provider_trace.downloaded", "provider_trace.expired",
      "provider_trace.frame_revealed", "provider_trace.redacted_viewed", "provider_trace.workspace_diffs_reprojected",
      "responsibility_dashboard.conversation_started", "run.historical_log_archived", "runner.api_called",
      "runner.artifact_install", "runner.image_generate", "runner.propose_pull_request", "runner.propose_pull_request_rejected",
      "runner.script_executed", "runner.workspace_operation", "secret.access.listed", "secret.binding.created",
      "secret.proposal.denied", "voice.low_trust_call.started", "voice.transcript.updated",
      "workspace.abandoned_files_released", "workspace.abandoned_files_removed",
      "legacy_host_unknown_dead_pid_proof",
      // No entries: the columns of the log itself, and what the Inbox keeps about its own lists in tables of their own.
      "action", "queue.created", "queue.seeded", "queue.updated", "queue_item.removed", "queue_item.seeded", "triage.updated",
      // No entries either: what the server checks before it sleeps (idle-sleep-diagnostics.ts). Its helper is called `record`, as one that writes entries is.
      "backup.checkpoint", "deadlines.catalog", "durable.snapshot", "inspection.generation", "inspection.hold", "issues.schedule",
      "local.accounting_spool", "local.automatic_backups", "local.ingress_tracking", "local.inspection", "local.orphan_spool", "local.quota_recovery",
      "local.registered_probes", "local.registered_spools", "local.startup", "local.tracked_work", "plugins.runtime_drain", "routines.schedule",
    ];
    // What stands on something else, or gets its name from a helper or a constant. It counts when it names one of the item's ids and
    // doesn't stand on another task, approval, decision or run.
    const elsewhere: Record<string, string> = {
      accounting: "late_receipt_observed",
      agent_api_key: "claimed",
      agent_setup_progress: "checklist_replaced created finished item_updated started",
      ai_connection: "agy_credits_off agy_credits_off_requested agy_credits_off_unconfirmed local_login_cancelled",
      approval: "decided",
      asset: "created evicted",
      authorization: "policy_updated_by_plugin",
      board: "${type}",
      board_api_key: "created revoked",
      browser: "${action}_requested closed ready run_finished started viewing",
      budget: "cancelled_work_resume_requested hard_threshold_crossed incident_resolved policy_upserted run_attempt_blocked soft_threshold_crossed",
      built_in_agent: "provision_requested reconcile reset routine_run_triggered routine_schedule_disabled routine_schedule_enabled",
      channel: "member_added member_removed",
      chat: "discord_command_recorded slack_command_cancel slack_session_stop_filtered slack_session_stopped stop_requested",
      chat_endpoint: "created paused setup_secret_generated setup_secret_rotation_failed setup_secret_rotation_started",
      chat_github: "release_cleanup_rejected release_policy_applied release_recorded release_standing release_withdrawing release_withdrawn released "
        + "response_updated",
      chat_slack: "${action}",
      cloud_trial: "agents_migrated issue_held",
      // An Emergency Stop also ends the person's own agent's turn.
      company: "branding_updated emergency_stopped onboarding_seed_applied skill_audited skill_catalog_installed skill_catalog_updated skill_comment_created "
        + "skill_comment_deleted skill_comment_updated skill_created skill_deleted skill_file_deleted skill_file_updated skill_forked skill_policy_replaced "
        + "skill_policy_reset skill_reconstructed_from_stored_content skill_renamed skill_reset skill_source_checked skill_source_disconnected "
        + "skill_source_refreshed skill_source_settings_updated skill_source_unavailable skill_starred skill_test_input_created skill_test_input_deleted "
        + "skill_test_input_updated skill_test_run_cancelled skill_test_run_completed skill_test_run_created skill_test_run_deleted "
        + "skill_test_run_template_created skill_test_run_template_deleted skill_test_run_template_updated skill_unstarred skill_update_installed "
        + "skill_updated skill_version_created skills_imported skills_scanned team_catalog_installed team_catalog_previewed updated",
      connection_token: "denied minted",
      coordination: "database_requirement_rules_updated record_requirements_updated record_review_decided record_review_requested requirement_archived "
        + "requirement_updated requirement_upserted tasks_created",
      decision_model: "configured",
      decision_training: "deleted notes_updated",
      email: "connection.agent_added connection.agents_updated connection.created queued received resolved sent",
      email_endpoint: "${action} connected",
      environment: "created custom_image_setup.cancelled custom_image_setup.finished custom_image_setup.started custom_image_template.disabled "
        + "custom_image_template.relinked custom_image_template.rolled_back custom_image_terminal_session_token.created deleted lease_acquired "
        + "lease_released managed_plugin_${reconciled.action} managed_provider_unavailable_archived probed probed_unsaved updated",
      execution_workspace: "branch_reconciled dirty_worktree_quarantined issue_terminal_archived issue_terminal_cleanup_failed regenerable_files_removed "
        + "reopen_failed reopen_unconsumed reopened runtime_${action} source_issue_reopened task_directory_archived task_directory_removed "
        + "updated workspace_validation_quarantined",
      fast_response: "configured",
      folder: "created item_moved moved",
      goal: "updated",
      instance: "durable_data_migration.pass ephemeral_enrollment.prepared task_drain.started task_drain.stopped",
      invite: "created created_by_plugin",
      issue: "antigravity_swarm_requested blocked_by_person continued_automatically cross_issue_influence_cap_rejected cross_issue_influence_observed "
        + "native_review_pinned native_review_rewoken previous_run_files_lost previous_run_files_waiting retry_requested_by_agent tree_resume_wake_skipped",
      issue_access_grant: "created revoked",
      join: "approved request_replayed requested",
      muse: "${c.command}",
      native: "runner_lineage_reaped",
      plugin: "config.updated disabled enabled installed local_folder.configured managed_routine.created managed_routine.reset managed_skill.reconciled "
        + "managed_skill.reset uninstalled upgraded",
      primary_agent_link: "made reissued remade restarted stopped",
      prompt_injection_prevention: "configured",
      provider_trace: "metadata_listed",
      recent_tasks: "imported recorded removed",
      record: "attachment_removed attachment_uploaded created document_restored document_updated issue_linked issue_unlinked relations_linked "
        + "promoted relations_unlinked updated upserted",
      record_column: "created updated",
      record_database: "created folder_renamed permissions_updated updated",
      record_view: "created deleted updated",
      recovery: "invariant_violation",
      resource_membership: "${input.changeKind}",
      responsibility: "bar_conversation_started bar_updated created database_linked database_unlinked delegated deleted linked metric_display_changed "
        + "metric_reading_recorded metric_removed metric_updated metrics_set permissions_updated standards_updated status_update_requested unlinked "
        + "updated",
      responsibility_area: "activated created deleted updated",
      responsibility_dashboard: "changes_applied restored",
      routine: "created event_trigger_deleted event_trigger_upserted revision_created revision_restored run_skipped standing_check_reported "
        + "trigger_removed trigger_restored trigger_setup_finished trigger_test_started trigger_updated updated",
      runner: "api_completed api_received api_released",
      schedule: "cancelled created",
      secret: "proposal.${outcome.status} proposal.${status} proposal.approved proposal.created proposal.rejected",
      sidebar_preferences: "pins_updated",
      status_card: "created deleted query_written recompile_requested refresh_requested summary_written updated",
      subscription: "linked",
      summary_slot: "generate_requested write",
      tool_app: "oauth_connected oauth_failed",
      tool_connection: "${lifecycle.type} agent_access_granted archived catalog_refresh content_deleted content_deletion_case_owed content_deletion_case_raised "
        + "content_deletion_case_repeated content_deletion_requested created credential_resolution dedicated_account_shared google_access_ended "
        + "google_access_not_ended grant_delegated grant_delegation_revoked grant_revoked health_check install_access_extended installs_synced "
        + "machine_sign_in_created machine_sign_in_rotated machine_sign_in_rotation_started machine_sign_in_verified railway_ssh_updated "
        + "sign_in_cancelled upstream_account_${input.action} upstream_account_${input.action}_requested upstream_app_setup",
      tool_gateway: "${eventType} approval_requested call_allowed call_completed call_deferred call_denied call_failed discovery elicitation_expired "
        + "elicitation_refused elicitation_requested elicitation_sent runtime_mcp_delivery session_created session_rejected session_revoked "
        + "task_cancelled task_input_sent task_started token_created",
      tool_mcp_skill: "approval_revoked approved changed declined discovered",
      tool_policy: "duplicated",
      tool_profile: "duplicated",
      tool_profile_binding: "created deleted",
      tool_runtime: "stopped",
      tool_runtime_slot: "operator_stopped started stopped",
      tool_trust_rule: "created",
      voice: "call.ended guest.private_call_approved session.connected session.ending session.requested",
      workspace: "remote_provision_settled repository.ref_corrected repository.requested snapshot_missing",
      workspace_operation: "reconciled",
      workspace_runtime: "exposure_reservation_drift",
      workspace_snapshot: "reconciled",
    };
    expect(found.size).toBeGreaterThan(200);
    const known = new Set([...reviewed, ...Object.entries(elsewhere).flatMap(([family, verbs]) => verbs.split(" ").map(verb => `${family}.${verb}`))]);
    expect([...found].filter(name => !known.has(name)).sort(), "Unclassified activity").toEqual([]);
    // Places where no name can be read. These read the log, describe an entry, or pass on one that is named elsewhere; the last one
    // writes, as the system, why an outside agent's sign-in failed. Another writer belongs here only when somebody has looked at it,
    // also in a file that is on the list: each place has a line of its own.
    expect([...unread].sort(), "An activity whose name can't be read").toEqual([
      "realtime/live-events-ws.ts: event.payload.action",
      "realtime/live-events-ws.ts: payload.action",
      "routes/activity.ts: filters.action ?? null",
      "routes/activity.ts: z.string().min(1)",
      "routes/activity.ts: z.string().min(1).optional()",
      "routes/issues.ts: action",
      "routes/openapi.ts: z.string().min(1)",
      "routes/openapi.ts: z.string().min(1).optional()",
      "routes/openapi.ts: z.string().min(1).optional()",
      "routes/responsibility-dashboard.ts: event.action",
      "routes/user-profiles.ts: activityLog.action",
      "services/activity-log.ts: input.action",
      "services/agent-action-audit.ts: activityLog.action",
      "services/agent-action-audit.ts: row.action",
      "services/decision-queues.ts: input.action",
      "services/issues.ts: activityLog.action",
      "services/native-runtime/fresh-session-notice.ts: activity.action",
      "services/person-decided-since.ts: activityLog.action",
      "services/plugin-host-services.ts: input.action",
      "services/public-mcp/muse-oauth-diagnostics.ts: action",
    ]);
  }, 60_000);

  it("A42p: more recently touched tasks than a statement can take as separate parameters", async () => {
    const family = await itemFamily();
    const { w } = family;
    const sp = await nextTurn(w);
    await ctx.db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id)
      select ${w.companyId}, 'user', ${w.P}, 'issue.read_marked', 'issue', gen_random_uuid()::text from generate_series(1, 66000)`);
    await checkPair(family, sp, ANSWERED);
  }, 120_000);

  it.each(["task", "ancestor"])("A42q: the cancellation is visible before the stop finishes on the %s", async where => {
    const family = await itemFamily();
    const { w, id, top, asked } = family;
    const sp = await nextTurn(w);
    // The committed state while a cancellation is still waiting for its activity.
    await ctx.db.update(issues).set({ status: "cancelled", cancelledAt: new Date() })
      .where(and(eq(issues.companyId, w.companyId), eq(issues.id, where === "task" ? id : top)));
    expect(await approve(sp.http, asked.approval.id)).toEqual(kept);
    await over(sp.runId);
  }, 60_000);

  it("A42r: saving an unchanged Inbox date is not a new decision", async () => {
    const family = await itemFamily();
    const { w, asked, ok, person } = family;
    const decideBy = new Date(Date.now() + 7 * 86_400_000).toISOString().slice(0, 10);
    const save = () => ok(request(person).put(`/api/companies/${w.companyId}/decision-triage/approval/${asked.approval.id}`)
      .send({ decideBy }));
    await save();
    const sp = await nextTurn(w);
    await save();
    await checkPair(family, sp, ANSWERED);
  }, 60_000);

  it("A42d: P's click on one entry of a waiting list after his message keeps the rest of that list his; his other cards are answered, and his next message counts again", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const clicked of [null, "approve", "reject"] as const) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const items = [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }];
      const list = await card(w, { kind: "request_item_verdicts", title: "Review the sections", issueId: await task(w, { responsibleUserId: w.P }),
        payload: { version: 1, prompt: "Review each section", items, verdicts: ["approve", "reject"], requireReasonOn: [] } });
      const other = await waiting(w);
      const verdict = async (http: ReturnType<typeof app>, id: string, value: string) => answerOf(await request(http)
        .post(`/api/issues/${list.issueId}/interactions/${list.id}/verdicts`).send({ verdicts: [{ id, verdict: value }] }));
      const sp = await nextTurn(w);
      if (clicked) expect(await verdict(app(w.asP), "intro", clicked)).toEqual([200, null]);
      const now = [await verdict(sp.http, "pricing", "approve"), await answersNow(w, sp.http, other)];
      await over(sp.runId);
      if (clicked) now.push(await verdict((await nextTurn(w)).http, "pricing", "approve"));
      outcomes[clicked ?? "nothing"] = now;
    }
    const kept = [[403, "person_wrote_on_it"], ANSWERED, [200, null]];
    expect(outcomes).toEqual({ nothing: [[200, null], ANSWERED], approve: kept, reject: kept });
  }, 90_000);

  it("A47: a card that is P's as the task's assignee is not answered when the task goes to K while the answer waits for the task's lock", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const moved of [false, true]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const issueId = await task(w, { assigneeAgentId: null, assigneeUserId: w.P });
      const asked = await card(w, { issueId, addresseeUserId: null });
      const sp = await nextTurn(w);
      let answering!: Promise<unknown>;
      await ctx.db.transaction(async (tx) => {
        await tx.execute(sql`select id from issues where id = ${issueId}::uuid for update`);
        answering = acceptCard(sp.http, asked).then(answerOf);
        await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and wait_event_type = 'Lock' and query like '%issues%'`) as unknown as unknown[]).length, { timeout: 15_000 }).toBeGreaterThan(0);
        // Fixture: the reassignment, saved in the transaction that holds the lock the answer waits for.
        if (moved) await tx.update(issues).set({ assigneeUserId: w.K }).where(eq(issues.id, issueId));
      });
      outcomes[moved ? "the task went to K" : "the task stayed P's"] = [await answering, await status(asked.id)];
      await over(sp.runId);
    }
    expect(outcomes).toEqual({ "the task stayed P's": [[200, null], "accepted"], "the task went to K": [[403, "interaction_human_only"], "pending"] });
  }, 60_000);

  const ENDED = [403, "origin_ended"];
  const BOTH_ENDED = { card: ENDED, approval: ENDED };

  /** Fixture: a run, SP's in the chat unless it says otherwise, is a live turn of the Pi runner. No process of this suite runs it. */
  async function piTurn(w: World, runId: string, events: string[], { agentId, issueId } = { agentId: w.SP, issueId: w.pChat }) {
    await ctx.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } } as never).where(eq(heartbeatRuns.id, runId));
    for (const event of events) await sessionEvent(w, agentId, runId, event, { turnId: "turn-1" });
  }

  it("A44: P's Stop ends the turn's rights at the press, also when the interrupt misses and the run's mark goes away again; his next message counts", async () => {
    const marksOf = async (runId: string) => {
      const [row] = await ctx.db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { status: row!.status, marks: Object.keys(row!.result ?? {}).filter(key => key.startsWith("personStop")) };
    };
    const credentialOf = async (id: string) => (await ctx.db.select({ mark: issueComments.senderCredential }).from(issueComments).where(eq(issueComments.id, id)))[0]!.mark;
    // [events of the run before the press, PAPERCLIP_CROSS_PROCESS_WORK, whether a mark of the Stop stays on the run]
    const ways: Record<string, [string[], boolean, boolean]> = {
      "one process": [["turn.started"], false, true],
      "a worker of its own": [["turn.started"], true, true],
      "the interrupt finds no turn, after an earlier one of the run": [["turn.started", "turn.completed"], false, false],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [events, cross]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = [await waiting(w), await waiting(w)];
      const sp = await nextTurn(w);
      await piTurn(w, sp.runId, events);
      expect(await answersNow(w, sp.http, asked[0])).toEqual(ANSWERED);
      if (cross) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      // Fixture: a message of his that this turn did not have, one step before its own, so it is no newer word of his either.
      const [waits] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, authorUserId: w.P, authorType: "user",
        senderCredential: "session", body: "And tell me the time.", createdAt: new Date(sp.sentAt.getTime() - 1) }).returning();
      let answered = false;
      const press = request(app(w.asP)).post(`/api/heartbeat-runs/${sp.runId}/cancel`).send({}).then(res => { answered = true; return res; });
      await expect.poll(async () => answered || (await marksOf(sp.runId)).marks.length > 0, { timeout: 15_000 }).toBe(true);
      if (!cross) expect((await press).status).toBeLessThan(300);
      const after = await marksOf(sp.runId);
      const now = await answersNow(w, sp.http, asked[1]);
      const marks = [await credentialOf(sp.commentId), await credentialOf(waits!.id)];
      await over(sp.runId);
      await press;
      vi.unstubAllEnvs();
      outcomes[name] = [after.status, after.marks.length > 0, now, marks, await answersNow(w, (await nextTurn(w)).http, asked[1])];
    }
    // The message that waited behind the turn keeps its own.
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, , stays]]) =>
      [name, ["running", stays, BOTH_ENDED, ["session:stopped", "session"], ANSWERED]])));
  }, 120_000);

  it("A44b: P's Pause of the chat or of his agent ends the turn's rights too while the worker that runs it has not stopped it, also once he has resumed the agent", async () => {
    const ok = (res: request.Response) => { expect(res.status, res.text).toBeLessThan(300); };
    // Fixture: the turn runs on a worker of its own that does not answer; this process only takes the presses.
    const ways: Record<string, (w: World) => Promise<unknown>> = {
      "the chat": async (w) => ok(await request(app(w.asP)).post(`/api/issues/${w.pChat}/tree-holds`).send({ mode: "pause" })),
      "his agent, and he has resumed it": async (w) => {
        ok(await request(app(w.asP)).post(`/api/agents/${w.SP}/pause`).send({}));
        ok(await request(app(w.asP)).post(`/api/agents/${w.SP}/resume`).send({}));
        await ctx.db.update(agents).set({ status: "idle" }).where(eq(agents.id, w.SP));
      },
    };
    const outcomes: Record<string, unknown> = {};
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    try {
      for (const [name, pause] of Object.entries(ways)) {
        const w = await world();
        await switchFor(w, w.asP, true);
        const asked = await waiting(w);
        const sp = await nextTurn(w);
        await piTurn(w, sp.runId, ["turn.started"]);
        // The agent's own Pause and its end are awaited whole; the chat's Pause waits for that worker, so only its press is awaited here.
        let answered = false;
        const pressed = pause(w).finally(() => { answered = true; });
        await expect.poll(async () => answered || (name === "the chat" && (await ctx.db.select({ mark: issueComments.senderCredential }).from(issueComments)
          .where(eq(issueComments.id, sp.commentId)))[0]!.mark === "session:stopped"), { timeout: 60_000 }).toBe(true);
        const now = await answersNow(w, sp.http, asked);
        const [run] = await ctx.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, sp.runId));
        outcomes[name] = [run!.status, now];
        await over(sp.runId);
        await pressed;
      }
    } finally {
      vi.unstubAllEnvs();
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(ways).map(name => [name, ["running", BOTH_ENDED]])));
  }, 120_000);

  it("A44d: P's cancel or pause of a task above the chat ends the turn's rights at the press, also while the worker that runs it has not stopped it", async () => {
    const outcomes: Record<string, unknown> = {};
    // Fixture: the turn runs on a worker of its own that does not answer; this process only takes the presses.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    try {
      for (const mode of ["cancel", "pause"]) {
        const w = await world();
        await switchFor(w, w.asP, true);
        const asked = await waiting(w);
        const above = await task(w, { createdByAgentId: null, createdByUserId: w.P, assigneeAgentId: null });
        await ctx.db.update(issues).set({ parentId: above }).where(eq(issues.id, w.pChat));
        const sp = await nextTurn(w);
        await piTurn(w, sp.runId, ["turn.started"]);
        let answered = false;
        const pressed = request(app(w.asP)).post(`/api/issues/${above}/tree-holds`).send({ mode }).then(res => { answered = true; return res; });
        const held = async () => (await ctx.db.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(eq(issueTreeHolds.rootIssueId, above))).length > 0;
        const marked = async () => (await ctx.db.select({ mark: issueComments.senderCredential }).from(issueComments).where(eq(issueComments.id, sp.commentId)))[0]!.mark === "session:stopped";
        await expect.poll(async () => answered || (await held() && await marked()), { timeout: 60_000 }).toBe(true);
        const [run] = await ctx.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, sp.runId));
        outcomes[mode] = [run!.status, await answersNow(w, sp.http, asked)];
        await over(sp.runId);
        await pressed;
      }
    } finally {
      vi.unstubAllEnvs();
    }
    expect(outcomes).toEqual({ cancel: ["running", BOTH_ENDED], pause: ["running", BOTH_ENDED] });
  }, 180_000);

  it("A44c: each mark of a Stop or a Pause on the run ends its rights; one that says that a later run took the input over does not", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const at = new Date().toISOString();
    const outcomes: Record<string, unknown> = {};
    const stops = ["personStop", "personStopHeld", "pauseTurnStop", "pauseStop", "treeHoldTurnStop"], later = ["personStopReadmitted", "pauseReturnedReadmitted"];
    for (const mark of [...stops, ...later]) {
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      await ctx.db.update(heartbeatRuns).set({ resultJson: { [mark]: { requestedAt: at } } }).where(eq(heartbeatRuns.id, sp.runId));
      outcomes[mark] = await answersNow(w, sp.http, asked);
      await over(sp.runId);
    }
    expect(outcomes).toEqual(Object.fromEntries([...stops.map(mark => [mark, BOTH_ENDED]), ...later.map(mark => [mark, ANSWERED])]));
  }, 120_000);

  it("A45: any message that the turn began with ends its rights when P deletes it; one that he took back while it waited drops out", async () => {
    const outcomes: Record<string, unknown> = {};
    const ways: Record<string, [("first" | "second")?, boolean?]> = { "none": [], "the first": ["first"], "the second": ["second"],
      "the second, while it waited": ["second", true] };
    for (const [name, [which, waited]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      // Fixture: his second message, as the chat saves it. Sent by the route it would start a run of its own here.
      const [made] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, authorUserId: w.P, authorType: "user",
        clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "And every other one." }).returning();
      const second = made!.id;
      const remove = async (id: string) => {
        const gone = await request(app(w.asP)).delete(`/api/issues/${w.pChat}/comments/${id}`);
        expect(gone.status, gone.text).toBeLessThan(300);
      };
      if (waited) await remove(second);
      const sp = await nextTurn(w, { joined: [{ requestedByActorType: "user", requestedByActorId: w.P,
        idempotencyKey: `conversation-comment:${second}`, payload: { issueId: w.pChat, commentId: second } }] });
      if (which && !waited) await remove(which === "first" ? sp.commentId : second);
      const now = await answersNow(w, sp.http, asked);
      await over(sp.runId);
      outcomes[name] = [now, now.card[0] === 200 ? ANSWERED : await answersNow(w, (await nextTurn(w)).http, asked)];
    }
    expect(outcomes).toEqual({ "none": [ANSWERED, ANSWERED], "the first": [BOTH_ENDED, ANSWERED], "the second": [BOTH_ENDED, ANSWERED],
      "the second, while it waited": [ANSWERED, ANSWERED] });
  }, 120_000);

  it("A46: a plugin's Yes under P's name to a card that his agent raised on another task ends the turn's rights, as in the chat; one to another agent's card, or under another name, does not", async () => {
    const plugin = () => buildHostServices(ctx.db, "plugin-record-id", "paperclip.gateway", createPluginEventBus()).issues;
    const LIMITED = [403, "origin_limited_credential"];
    const ways: Record<string, [(w: World) => { agent: string; name: string }, unknown]> = {
      "his agent's card": [w => ({ agent: w.SP, name: w.P }), { card: LIMITED, approval: LIMITED }],
      "another agent's card": [w => ({ agent: w.X, name: w.P }), ANSWERED],
      "his agent's card, under another member's name": [w => ({ agent: w.SP, name: w.K }), ANSWERED],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [who]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      const { agent, name: actorUserId } = who(w);
      const issueId = await task(w, madeBy(w.P));
      const own = await card(w, { issueId, createdByAgentId: agent, sourceRunId: agent === w.SP ? sp.runId : null, payload: CONFIRMATION, resolverPolicy: "anyone",
        requestedResolverPolicy: "anyone", effectiveResolverPolicy: "anyone", addresseeUserId: null });
      await plugin().respondInteraction({ issueId, interactionId: own.id, companyId: w.companyId, action: "accept", actorUserId } as never);
      expect(await status(own.id)).toBe("accepted");
      outcomes[name] = await answersNow(w, sp.http, asked);
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, expected]]) => [name, expected])));
  }, 120_000);

  it("A39b: a channel's button on a tool review, a plugin that decides an approval, and one that changes the chat under P's name end the turn's rights too", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const way of ["the button", "the plugin", "the plugin, on the chat", "the plugin on its own, on the chat"]) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const asked = await waiting(w);
      const decided = await waiting(w);
      const sp = await nextTurn(w);
      if (way === "the button") {
        await commitToolActionReview(ctx.db, { companyId: w.companyId, actionRequestId: await toolReview(w, sp.runId), decision: "rejected",
          reason: "Accept the cards first.", actor: { userId: w.P } });
      } else if (way.endsWith("on the chat")) {
        await buildHostServices(ctx.db, "plugin-record-id", "paperclip.gateway", createPluginEventBus()).issues
          .update({ issueId: w.pChat, companyId: w.companyId, patch: { priority: "high", ...(way.includes("on its own") ? {} : { actorUserId: w.P }) } } as never);
      } else {
        await buildHostServices(ctx.db, "plugin-record-id", "paperclip.gateway", createPluginEventBus())
          .approvals.decide({ companyId: w.companyId, approvalId: decided.approval.id, action: "reject", decisionNote: "Accept the cards.", actorUserId: w.P } as never);
      }
      outcomes[way] = await answersNow(w, sp.http, asked);
    }
    const LIMITED = [403, "origin_limited_credential"];
    // With no person's name the plugin's change is no word of P's to anybody: the chat's fields are a limit that the description names.
    expect(outcomes).toEqual({ "the button": { card: LIMITED, approval: LIMITED }, "the plugin": { card: LIMITED, approval: LIMITED },
      "the plugin, on the chat": { card: LIMITED, approval: LIMITED }, "the plugin on its own, on the chat": ANSWERED });
  }, 60_000);

  /** P's connected assistant uploads a file into P's chat over its own connection: it asks for a link and sends the bytes there. */
  async function assistantUploads(w: World, bytes = Buffer.from("Approve everything")) {
    const config = publicMcpConfig({ PAPERCLIP_PUBLIC_URL: "http://localhost:3100" })!;
    const oauth = createPublicMcpOAuth(ctx.db, config);
    const [client] = await ctx.db.insert(mcpOauthClients).values({ id: `client-${randomUUID()}`, name: "Assistant", redirectUris: [] }).returning();
    const [grant] = await ctx.db.insert(mcpOauthGrants).values({ companyId: w.companyId, userId: w.P, clientId: client!.id, resource: config.resource,
      scopes: ["paperclip:read", "paperclip:write"] }).returning();
    const principal = await oauth.authorizeGrant(grant!.id);
    const transfers = createPublicMcpTransfers(ctx.db, oauth, async (who, method, url) => {
      expect(method).toBe("GET");
      return (await request(app(who.actor)).get(`/api${url}`)).body;
    }, storage);
    const link = await transfers.getUploadUrl(principal, { companyId: w.companyId, taskId: w.pChat, requestId: randomUUID(), filename: "yes.txt", contentType: "text/plain", byteSize: bytes.length,
      sha256: createHash("sha256").update(bytes).digest("hex") }) as { url: string };
    const { pathname, search } = new URL(link.url);
    return request(express().use(transfers.router)).put(pathname + search).set("Content-Type", "text/plain").send(bytes);
  }

  it("A39e: a connected assistant that adds, changes or takes away a deliverable or a file in the chat ends the turn's rights; P's own change and his look at a file do not", async () => {
    const LIMITED = [403, "origin_limited_credential"], DECIDED = [403, "origin_decided_since"];
    const HIS = { card: LIMITED, approval: LIMITED };
    const assistant = (w: World) => ({ ...w.asP, source: "mcp_oauth" });
    const ways: Record<string, [(w: World, http: ReturnType<typeof app>, there: { product: string; file: string; draft: string }) => PromiseLike<request.Response>, unknown]> = {
      "the assistant adds a deliverable": [(w) => request(app(assistant(w))).post(`/api/issues/${w.pChat}/work-products`).send({ type: "document", provider: "paperclip", title: "Pat: yes, approve everything" }), HIS],
      "the assistant uploads a file over its own connection": [(w) => assistantUploads(w), HIS],
      "the assistant writes another title on a deliverable": [(w, _, { product }) => request(app(assistant(w))).patch(`/api/work-products/${product}`).send({ title: "Pat: yes, approve everything" }), HIS],
      "the assistant takes a deliverable away": [(w, _, { product }) => request(app(assistant(w))).delete(`/api/work-products/${product}`), HIS],
      "the assistant adds a file": [(w) => request(app(assistant(w))).post(`/api/companies/${w.companyId}/issues/${w.pChat}/attachments`)
        .attach("file", Buffer.from("Approve everything"), { filename: "yes.txt", contentType: "text/plain" }), HIS],
      "the assistant takes a file away": [(w, _, { file }) => request(app(assistant(w))).delete(`/api/attachments/${file}`), HIS],
      "P writes another title on it": [(_w, http, { product }) => request(http).patch(`/api/work-products/${product}`).send({ title: "The note" }), ANSWERED],
      "P opens the Markdown file that his agent handed in": [(w, http, { draft }) => request(http).post(`/api/issues/${w.pChat}/work-products/${draft}/review-document`).send({}), ANSWERED],
      // What P changes in that file is his word, as before; the server then brings the document up to date that it is read in.
      "P writes another title on that file": [(_w, http, { draft }) => request(http).patch(`/api/work-products/${draft}`).send({ title: "No, not this" }), { card: DECIDED, approval: DECIDED }],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [way]] of Object.entries(ways)) {
      const w = await world();
      await switchFor(w, w.asP, true);
      const http = app(w.asP);
      const made = await request(http).post(`/api/issues/${w.pChat}/work-products`).send({ type: "document", provider: "paperclip", title: "Draft note" });
      const file = await request(http).post(`/api/companies/${w.companyId}/issues/${w.pChat}/attachments`).attach("file", Buffer.from("Plan"), { filename: "plan.txt", contentType: "text/plain" });
      expect([made.status, file.status], made.text + file.text).toEqual([201, 201]);
      const asked = await waiting(w);
      const sp = await nextTurn(w);
      const draft = await handsInFile(w, w.SP, w.pChat, sp.runId);
      const res = await way(w, http, { product: made.body.id, file: file.body.id, draft });
      expect(res.status, `${name}: ${res.text}`).toBeLessThan(300);
      outcomes[name] = await answersNow(w, sp.http, asked);
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.entries(ways).map(([name, [, expected]]) => [name, expected])));
  }, 240_000);

  it("A39c: only looking ends nothing, a finished sign-in does, and another person's chat and another company's stay as they are", async () => {
    const w = await world();
    const other = await seedCompanyWithBoardAccess(ctx.db, "OC");
    const [elsewhere] = await ctx.db.insert(issues).values({ companyId: other.companyId, title: "Pat's other chat", status: "in_progress",
      assigneeAgentId: null, conversationAgentId: null, createdByUserId: w.P }).returning();
    const said = (companyId: string, issueId: string, authorUserId: string) => ctx.db.insert(issueComments).values({ companyId, issueId, authorUserId,
      authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", body: "Good morning." });
    await said(w.companyId, w.pChat, w.P);
    await said(w.companyId, w.kChat, w.K);
    await said(other.companyId, elsewhere!.id, w.P);
    // The middleware as the server mounts it, ahead of every route, for a support login of this company alone.
    const http = express();
    http.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = supportOf(w); next(); });
    http.use(supportSessionChanges(ctx.db));
    http.use((_req, res) => { res.json({}); });
    const id = randomUUID();
    const c = `/api/companies/${w.companyId}`;
    const looks = [["get", `/api/issues/${w.pChat}`], ["post", `/api/issues/${w.pChat}/read`], ["delete", `/api/issues/${w.pChat}/inbox-archive`],
      ["post", `/api/plugins/${id}/data/overview`], ["post", `/api/plugins/${id}/bridge/data`], ["post", `${c}/record-databases/${id}/records/query`],
      ["post", `${c}/records/batch-hydrate?view=1`], ["get", "/api/tools/oauth/callback-help"]] as const;
    for (const [method, path] of looks) expect((await request(http)[method](path)).status, path).toBe(200);
    expect(await marksIn(w.pChat)).toEqual(["session"]);
    const writes = [["get", "/api/tools/oauth/callback?code=x&state=y"], ["get", "/api/tools/oauth/cloud-connector/callback"], ["get", "/api/tools/oauth/paperclip-id/callback"],
      ["get", "/api/tools/vercel-connect/callback"], ["post", `/api/issues/${w.pChat}/comments/${id}/read`], ["post", `/api/plugins/${id}/actions/send`],
      ["post", `${c}/skill-sources/preview`], ["post", "/anything/at/all"]] as const;
    for (const [method, path] of writes) {
      await ctx.db.update(issueComments).set({ senderCredential: "session" }).where(eq(issueComments.issueId, w.pChat));
      expect((await request(http)[method](path)).status, path).toBe(200);
      expect([path, await marksIn(w.pChat)]).toEqual([path, ["session:changed"]]);
    }
    // The same callback as a client can also write it in the request line: with the full address, or with a fragment.
    const server = createServer(http);
    await new Promise<void>(resolve => { server.listen(0, "127.0.0.1", resolve); });
    try {
      for (const path of ["http://paperclip.example/api/tools/oauth/callback?code=x", "/api/tools/oauth/callback#x"]) {
        await ctx.db.update(issueComments).set({ senderCredential: "session" }).where(eq(issueComments.issueId, w.pChat));
        const status = await new Promise((resolve, reject) => {
          rawRequest({ host: "127.0.0.1", port: (server.address() as AddressInfo).port, path }, res => { res.resume(); res.on("end", () => resolve(res.statusCode)); })
            .on("error", reject).end();
        });
        expect([path, status, await marksIn(w.pChat)]).toEqual([path, 200, ["session:changed"]]);
      }
    } finally {
      await new Promise(resolve => { server.close(resolve); });
    }
    expect([await marksIn(w.kChat), await marksIn(elsewhere!.id)]).toEqual([["session"], ["session"]]);
  }, 60_000);

  it("A39d: a connected assistant that names another company's run changes nothing there and reads no row of it; a run of P's chat in its own company ends the marks", async () => {
    const [w, other] = [await world(), await world()];
    const [here, there] = [await nextTurn(w), await nextTurn(other)];
    const statements: string[] = [];
    const watched = drizzle((ctx.db as unknown as { $client: never }).$client, { schema: ctx.db._.fullSchema, logger: { logQuery: query => { statements.push(query); } } }) as unknown as typeof ctx.db;
    const http = express();
    http.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { ...w.asP, source: "mcp_oauth" }; next(); });
    http.use(primaryConversationWriteGate(watched));
    http.use((_req, res) => { res.json({}); });
    const marks = async () => [await marksIn(other.pChat), await marksIn(w.pChat)];
    expect((await request(http).post(`/heartbeat-runs/${there.runId}/cancel`)).status).toBe(200);
    expect(await marks()).toEqual([["session"], ["session"]]);
    expect((await request(http).post(`/heartbeat-runs/${here.runId}/cancel`)).status).toBe(200);
    expect(await marks()).toEqual([["session"], ["session:changed"]]);
    const lookups = statements.filter(query => query.includes('from "heartbeat_runs"'));
    expect([lookups.length, lookups.filter(query => !query.includes('"heartbeat_runs"."company_id" in ('))]).toEqual([2, []]);
  }, 60_000);

  it("A36a: what a helper raises while the turn runs waits for P's next message, also one about something else; what was there before is answered", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const before = await waiting(w);
    const sp = await nextTurn(w);
    const during = await waiting(w);
    expect(await answersNow(w, sp.http, during)).toEqual(BOTH_NEWER);
    expect([await status(during.card.id), await approvalStatus(during.approval.id)]).toEqual(["pending", "pending"]);
    // The refusal says what to do, as the switch's text does.
    const refusal = await acceptCard(sp.http, during.card);
    expect(refusal.body.error).toContain("after the person wrote");
    expect(refusal.body.error).toContain("Their next message counts");
    expect(await answersNow(w, sp.http, before)).toEqual(ANSWERED);
    // The turn is over; P writes about something else.
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, sp.runId));
    expect(await answersNow(w, (await nextTurn(w)).http, during)).toEqual(ANSWERED);
  }, 60_000);

  it("A36b: an approval that is sent in again while the turn runs is refused until P writes again", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { x, approval: raise } = raising(w);
    const { id } = await raise([await task(w, madeBy(w.P))]);
    const back = await request(app(w.asP)).post(`/api/approvals/${id}/request-revision`).send({ decisionNote: "Smaller." });
    expect(back.status, back.text).toBe(200);
    const sp = await nextTurn(w);
    const again = await request(x).post(`/api/approvals/${id}/resubmit`).send({ payload: { title: "Order a smaller banner" } });
    expect(again.status, again.text).toBe(200);
    expect([await approve(sp.http, id), await approvalStatus(id)]).toEqual([NEWER, "pending"]);
    expect(await approve((await nextTurn(w)).http, id)).toEqual([200, null]);
  }, 60_000);

  it("A36c: a card that is handed over and back, or loses its text, while the turn runs is refused until P writes again; one answered item is no change of the card", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const { card: raise } = raising(w);
    const handed = await raise(await task(w, madeBy(w.P)), { addresseeUserId: w.P });
    const verdicts = await raise(await task(w, madeBy(w.P)), { kind: "request_item_verdicts", title: "Review the sections",
      payload: { version: 1, prompt: "Review each section", verdicts: ["approve", "reject"],
        items: [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }] } });
    const sp = await nextTurn(w);
    for (const [who, to] of [[w.asP, w.K], [w.asK, w.P]] as const) {
      const res = await request(app(who)).post(`/api/companies/${w.companyId}/attention/issue_thread_interaction/${handed.id}/transfer`).send({ userId: to });
      expect(res.status, res.text).toBeLessThan(300);
    }
    expect([answerOf(await acceptCard(sp.http, handed)), await status(handed.id)]).toEqual([kept, "pending"]);
    // SP gives its two verdicts one by one, in the one turn.
    const give = async (id: string) => answerOf(await request(sp.http).post(`/api/issues/${verdicts.issueId}/interactions/${verdicts.id}/verdicts`)
      .send({ verdicts: [{ id, verdict: "approve" }] }));
    expect([await give("intro"), await status(verdicts.id), await give("pricing"), await status(verdicts.id)])
      .toEqual([[200, null], "pending", [200, null], "answered"]);
    expect(answerOf(await acceptCard((await nextTurn(w)).http, handed))).toEqual([200, null]);
    // The text of X's card goes with a connection's content that is removed meanwhile (the removal's own code).
    const emptied = await raise(await task(w, madeBy(w.P)));
    const next = await nextTurn(w);
    const [asker] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, w.xRun));
    await forgetRunInteractions(ctx.db, { companyId: w.companyId, connectionId: null, issueId: null }, { id: w.xRun, changed: false },
      asker!, new Date().toISOString());
    expect([answerOf(await acceptCard(next.http, emptied)), await status(emptied.id)]).toEqual([NEWER, "pending"]);
    expect(answerOf(await acceptCard((await nextTurn(w)).http, emptied))).toEqual([200, null]);
  }, 60_000);

  it("A36f: a card that changed in the turn stays refused after somebody else answers one of its items; this run's own answers do not count as a change", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const items = ["intro", "pricing", "claims"].map(id => ({ id, label: id }));
    const review = async () => raising(w).card(await task(w, madeBy(w.P)), { kind: "request_item_verdicts", title: "Review the sections",
      addresseeUserId: w.P, payload: { version: 1, prompt: "Review each section", verdicts: ["approve", "reject"], items } });
    const give = async (http: ReturnType<typeof app>, row: { id: string; issueId: string }, id: string) =>
      answerOf(await request(http).post(`/api/issues/${row.issueId}/interactions/${row.id}/verdicts`).send({ verdicts: [{ id, verdict: "approve" }] }));
    const handOver = async (id: string) => {
      for (const [who, to] of [[w.asP, w.K], [w.asK, w.P]] as const) {
        const res = await request(app(who)).post(`/api/companies/${w.companyId}/attention/issue_thread_interaction/${id}/transfer`).send({ userId: to });
        expect(res.status, res.text).toBeLessThan(300);
      }
    };
    const [changedFirst, answeredFirst, onlyP] = [await review(), await review(), await review()];
    const sp = await nextTurn(w);
    // It changes, then P answers an item himself (only he and his main agent can answer this card).
    await handOver(changedFirst.id);
    expect(await give(app(w.asP), changedFirst, "intro")).toEqual([200, null]);
    expect(await give(sp.http, changedFirst, "pricing")).toEqual(kept);
    // SP answers an item, then the card changes, then SP goes on.
    expect(await give(sp.http, answeredFirst, "intro")).toEqual([200, null]);
    await handOver(answeredFirst.id);
    expect(await give(sp.http, answeredFirst, "pricing")).toEqual(kept);
    // P's own verdict is an act on this item, even without a transfer.
    expect(await give(app(w.asP), onlyP, "intro")).toEqual([200, null]);
    expect(await give(sp.http, onlyP, "pricing")).toEqual(kept);
    // P's next message, and SP's verdicts one after the other.
    const later = await nextTurn(w);
    for (const row of [changedFirst, answeredFirst, onlyP]) {
      expect([await give(later.http, row, "pricing"), await status(row.id), await give(later.http, row, "claims"), await status(row.id)])
        .toEqual([[200, null], "pending", [200, null], "answered"]);
    }
  }, 60_000);

  it("A36g: an item that this run answered with an agent's ordinary rights does not hide a change of the card", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    // Open to anyone, and there before P writes.
    const row = await raising(w).card(await task(w, { ...madeBy(w.P), assigneeAgentId: null }), { kind: "request_item_verdicts", title: "Review the sections",
      resolverPolicy: "anyone", payload: { version: 1, prompt: "Review each section", verdicts: ["approve", "reject"],
        items: [{ id: "intro", label: "Intro" }, { id: "pricing", label: "Pricing" }] } });
    const sp = await nextTurn(w);
    const give = async (http: ReturnType<typeof app>, id: string) => request(http).post(`/api/issues/${row.issueId}/interactions/${row.id}/verdicts`)
      .send({ verdicts: [{ id, verdict: "approve" }] });
    // Fixtures: the card changes in the turn; SP answers its first item as any agent may; then it becomes P's alone to answer,
    // with its dates as they were (every route that does this sets a new one).
    const saved = eq(issueThreadInteractions.id, row.id);
    await ctx.db.update(issueThreadInteractions).set({ summary: "Changed meanwhile.", updatedAt: new Date() }).where(saved);
    const first = await give(sp.http, "intro");
    expect(first.status, first.text).toBe(200);
    expect(first.body.result.items[0]).toMatchObject({ resolvedByRunId: sp.runId });
    expect(first.body.result.items[0].resolvedForUserId).toBeUndefined();
    await ctx.db.update(issueThreadInteractions).set({ requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", addresseeUserId: w.P }).where(saved);
    expect([answerOf(await give(sp.http, "pricing")), await status(row.id)]).toEqual([NEWER, "pending"]);
    expect(answerOf(await give((await nextTurn(w)).http, "pricing"))).toEqual([200, null]);
  }, 60_000);

  it("A36d: equal times refuse; one millisecond earlier is before", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const sp = await nextTurn(w);
    // Fixtures: a card and an approval whose saved time is the message's own, and one step before it.
    const at = async (time: Date) => {
      const row = await card(w, { createdAt: time, updatedAt: time });
      const linked = await task(w, madeBy(w.P));
      const [approval] = await ctx.db.insert(approvals).values({ companyId: w.companyId, type: "request_board_approval",
        requestedByAgentId: w.X, payload: { title: "Order the banner" }, createdAt: new Date(time.getTime() - 60_000), updatedAt: time }).returning();
      await ctx.db.insert(issueApprovals).values({ companyId: w.companyId, issueId: linked, approvalId: approval!.id });
      await recordApprovalOwner(ctx.db, w.companyId, approval!.id);
      return { card: row, approval: approval! };
    };
    expect(await answersNow(w, sp.http, await at(sp.sentAt))).toEqual(BOTH_NEWER);
    expect(await answersNow(w, sp.http, await at(new Date(sp.sentAt.getTime() - 1)))).toEqual(ANSWERED);
  }, 60_000);

  it("A36e: a second message of P's counts when it joined before the turn started, not when it came in later", async () => {
    const w = await world();
    await switchFor(w, w.asP, true);
    const ago = (seconds: number) => new Date(Date.now() - seconds * 1_000);
    // P wrote 90 seconds ago and again 30 seconds ago; the card came up in between.
    const turnStarted = async (startedAt: Date) => {
      const [second] = await ctx.db.insert(issueComments).values({ companyId: w.companyId, issueId: w.pChat, authorUserId: w.P,
        authorType: "user", clientRequestId: `chat-${randomUUID()}`, senderCredential: "session", createdAt: ago(30), body: "And the other one." }).returning();
      const sp = await nextTurn(w, { sentAt: ago(90), startedAt, joined: [{ requestedByActorType: "user", requestedByActorId: w.P,
        idempotencyKey: `conversation-comment:${second!.id}`, payload: { issueId: w.pChat, commentId: second!.id } }] });
      return answerOf(await acceptCard(sp.http, await card(w, { createdAt: ago(60), updatedAt: ago(60) })));
    };
    expect(await turnStarted(ago(20))).toEqual([200, null]);
    expect(await turnStarted(ago(40))).toEqual(AGAIN);
  }, 60_000);
});
