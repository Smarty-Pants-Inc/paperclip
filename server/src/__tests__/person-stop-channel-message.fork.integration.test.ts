// test-budget:allow-standalone-db: one chat-channel task per case; a person's Stop and Pi's hand-back read real rows.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals,
  companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, toolApplications, toolConnections } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { returnQueuedStopInput, settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { settleStalledHold } from "../services/stalled-turn.fork.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { createInboundWakeups } from "../services/chat-channels/inbound/wakeups.js";
import { createDurableChatWakeupRequest } from "../services/durable-chat-wakeup.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

// A GitHub review task: the GitHub channel posts each "GitHub review request" as a user comment authored
// by the Paperclip account the channel is linked to. When that same person presses Stop on the reviewer's turn, Pi
// hands back the steered review request (pi_stop_returned_input). It was never typed in that person's input box,
// so it must not go "back" there (where nobody would see it and no run takes it): it is admitted again like another
// person's message. The person's own message typed in Paperclip still goes back to their input box.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a person's Stop on a chat-channel task with a channel message", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("person-stop-channel-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    // Run admission is closed: an admitted run stays queued and is read from its row.
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A GitHub review task whose reviewer turn is running, stopped by the user the GitHub channel posts as. */
  async function stoppedReviewTurn() {
    const companyId = randomUUID(), agentId = randomUUID(), channelUser = `user-${randomUUID()}`;
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(authUsers).values({ id: channelUser, name: "Setup account", email: `${channelUser}@example.test`,
      createdAt: startedAt, updatedAt: startedAt });
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: channelUser, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Fork Reviewer", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    const [task] = await db.insert(issues).values({ companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: channelUser, originKind: "chat_channel" }).returning();
    const comment = async (body: string, at: Date, channel: boolean) => (await db.insert(issueComments).values({ companyId,
      issueId: task!.id, authorType: "user", authorUserId: channelUser, body, createdAt: at, updatedAt: at,
      // chat-channels.ts writes this on every inbound channel message (here, the GitHub review request).
      metadata: channel ? { version: 1, sourceChannel: "github", sections: [{ title: "GitHub sender", rows: [
        { type: "key_value", label: "Authority", value: "Linked Paperclip user" }] }] } : null }).returning())[0]!;
    const opening = await comment("GitHub review request (configuration revision 45). Review this new pull request.",
      new Date(startedAt.getTime() - 1_000), true);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, nativeIssueId: task!.id,
      scopeKind: "issue", status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      invocationSource: "assignment", responsibleUserId: channelUser,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: task!.id, taskId: task!.id, commentId: opening.id, wakeCommentId: opening.id,
        wakeReason: "External chat message received" } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
    // The PR's next push: the channel's next review request, steered into the running turn.
    const review = await comment("GitHub review request (configuration revision 45). Review the updated commits.",
      new Date(Date.now() - 20_000), true);
    // The same person's own message, typed in Paperclip's composer.
    const typed = await comment("Please also check the migration.", new Date(Date.now() - 10_000), false);
    const pressedAt = new Date(Date.now() - 1_000).toISOString();
    // The Stop route's mark (agents.ts / returnWakeComments): this person pressed Stop at pressedAt.
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || ${JSON.stringify({ personStop: { requestedAt: pressedAt, userId: channelUser } })}::jsonb` })
      .where(eq(heartbeatRuns.id, run!.id));
    return { companyId, agentId, channelUser, task: task!, run: run!, review, typed, pressedAt };
  }
  type Stopped = Awaited<ReturnType<typeof stoppedReviewTurn>>;
  const runRow = async (f: Stopped) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0]!;
  const returned = async (f: Stopped) => {
    const stop = (await runRow(f)).resultJson?.personStop as { returned?: string[] } | undefined;
    return stop?.returned ?? [];
  };
  const wakesCarrying = async (f: Stopped, commentId: string) => (await db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId)))
    .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));

  it("admits Pi's handed-back review request again, and returns only the person's typed message", async () => {
    const f = await stoppedReviewTurn();
    // Pi's interrupt ends the turn and hands back both steered messages (pi_stop_returned_input, in send order).
    const handBack = async () => settleProviderReturnedStopInput(db, await runRow(f), [f.review.id, f.typed.id]);
    await handBack();

    expect(await returned(f), "the person's typed message goes back to their input box").toContain(f.typed.id);
    expect(await returned(f), "the channel's review request is not the person's typing").not.toContain(f.review.id);
    const readmitted = await wakesCarrying(f, f.review.id);
    expect(readmitted, "the review request waits for the reviewer's next run").toHaveLength(1);
    expect(readmitted[0]).toMatchObject({ agentId: f.agentId, status: "deferred_issue_execution", runId: null,
      reason: "issue_commented" });
    expect(await wakesCarrying(f, f.typed.id), "the typed message is not sent to a run").toEqual([]);

    // A replay of the same hand-back adds nothing.
    await handBack();
    expect(await wakesCarrying(f, f.review.id)).toHaveLength(1);
    expect(await returned(f)).not.toContain(f.review.id);
  }, 60_000);

  it("keeps a review request still queued behind the stopped turn waiting for the next run", async () => {
    const f = await stoppedReviewTurn();
    const [queued] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "assignment", triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.channelUser,
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: f.review.id,
        _paperclipWakeContext: { issueId: f.task.id, taskId: f.task.id, source: "chat:github",
          wakeReason: "External chat message received", commentId: f.review.id, wakeCommentId: f.review.id,
          wakeCommentIds: [f.review.id] } } }).returning();

    await db.transaction(tx => returnQueuedStopInput(tx, { id: f.run.id, companyId: f.companyId, agentId: f.agentId,
      issueId: f.task.id }, { userId: f.channelUser, pressedAt: f.pressedAt }));

    const [kept] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queued!.id));
    expect(kept, "the Stop leaves the queued review request for the next run").toMatchObject({
      status: "deferred_issue_execution", runId: null });
    expect(queuedCommentIdsFromWakePayload(kept!.payload)).toContain(f.review.id);
    expect(await returned(f)).not.toContain(f.review.id);
  }, 60_000);
  /**
   * Two pushes (A, then B) reach a running GitHub review and are steered into it, each on its own chat receipt (the verified
   * inbound delivery: its id, conversation, provider and source; github/inbound-steering.ts coalesces it into the run). The
   * person the channel posts as presses Stop, and Pi hands back both.
   */
  async function steeredGitHubReview(options: { steer?: "github" | "manual" } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), channelUser = `user-${randomUUID()}`;
    const startedAt = new Date(Date.now() - 120_000);
    await db.insert(authUsers).values({ id: channelUser, name: "Setup account", email: `${channelUser}@example.test`,
      createdAt: startedAt, updatedAt: startedAt });
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `G${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: channelUser, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: channelUser, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "idle", lifecycleState: "ready",
      adapterType: "claude_local", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: channelUser, originKind: "chat_channel" }).returning();
    // The GitHub channel's own records: its endpoint on the agent, the task's conversation and the linked sender.
    const [application] = await db.insert(toolApplications).values({ companyId, name: "GitHub", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, uid: randomUUID(),
      name: "GitHub", transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "github",
      publicId: randomUUID(), assignedAgentId: agentId, status: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "github", providerAccountId: "app",
      externalId: "42", kind: "user" }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId: task!.id,
      externalConversationId: "paperclipai/paperclip:pull:418", externalLabel: "PR #418", state: "active" }).returning();
    const channelComment = async (body: string, at: Date) => (await db.insert(issueComments).values({ companyId, issueId: task!.id,
      authorType: "user", authorUserId: channelUser, body, createdAt: at, updatedAt: at,
      // chat-channels.ts writes this on every inbound channel message.
      metadata: { version: 1, sourceChannel: "github", sections: [{ title: "GitHub sender", rows: [
        { type: "key_value", label: "Authority", value: "Linked Paperclip user" }] }] } }).returning())[0]!;
    const opening = await channelComment("GitHub review request. Review this new pull request.", new Date(startedAt.getTime() - 1_000));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, nativeIssueId: task!.id,
      scopeKind: "issue", status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      invocationSource: "assignment", responsibleUserId: channelUser,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: task!.id, taskId: task!.id, source: "chat:github", wakeReason: "External chat message received",
        chatConversationId: conversation!.id, commentId: opening.id, wakeCommentId: opening.id, wakeCommentIds: [opening.id] } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
    /** A push: its comment, the channel's delivery and inbound action, and its receipt, steered into the running review. */
    const push = async (label: string, at: Date, state: "steered" | "waiting" = "steered") => {
      const comment = await channelComment(`GitHub review request. Review the updated commits (${label}).`, at);
      const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id, conversationId: conversation!.id,
        principalId: principal!.id, providerEventId: randomUUID(), deduplicationKey: randomUUID(), eventKind: "message",
        state: "processed", normalizedEvent: {}, createdAt: at }).returning();
      const [action] = await db.insert(chatActions).values({ companyId, endpointId: endpoint!.id, conversationId: conversation!.id,
        deliveryId: delivery!.id, principalId: principal!.id, kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${delivery!.id}`,
        status: "processed", createdAt: at, updatedAt: at,
        payload: { version: 1, agentId, issueId: task!.id, commentId: comment.id, sessionGeneration: conversation!.sessionGeneration,
          requestedByActorType: "user", requestedByActorId: channelUser } }).returning();
      const { idempotencyKey } = createDurableChatWakeupRequest({ id: action!.id, companyId, agentId, issueId: task!.id,
        commentId: comment.id, requestedByActorType: "user", requestedByActorId: channelUser, requestedAt: at, authorize: async () => {} });
      // Its receipt as the steer leaves it. GitHub's own steer coalesces it into the running review, with the steering
      // marker. A person's Steer cancels it once the provider ACKs (queued-comment-board-postgres.ts); the ACK names it.
      // A push that was not steered still waits on it.
      const manual = options.steer === "manual";
      await db.insert(agentWakeupRequests).values({ id: action!.id, idempotencyKey, companyId, agentId, source: "assignment",
        triggerDetail: "system", reason: "External chat message received", requestedByActorType: "user", requestedByActorId: channelUser,
        createdAt: at, requestedAt: at,
        ...(state === "waiting" ? { status: "deferred_issue_execution" }
          : manual ? { status: "cancelled", finishedAt: at } : { status: "coalesced", runId: run!.id, finishedAt: at }),
        payload: { issueId: task!.id, mutation: "chat_message_received", wakeCommentId: comment.id,
          ...(state === "steered" && !manual ? { githubSteering: { runId: run!.id, identityId: randomUUID(),
            commentUpdatedAt: at.toISOString(), commentDigest: "0".repeat(64) } } : {}),
          _paperclipWakeContext: { issueId: task!.id, taskId: task!.id, source: "chat:github", wakeReason: "External chat message received",
            chatConversationId: conversation!.id, commentId: comment.id, wakeCommentId: comment.id, wakeCommentIds: [comment.id] } } });
      return { comment, action: action!, delivery: delivery! };
    };
    const a = await push("A", new Date(Date.now() - 60_000));
    const b = await push("B", new Date(Date.now() - 30_000));
    const pressedAt = new Date(Date.now() - 1_000).toISOString();
    // The steers' acknowledgements (consumeSteeredWake), and the Stop route's mark: the channel's account pressed Stop.
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      wakeCommentIds: [opening.id, a.comment.id, b.comment.id] })}::jsonb`,
      resultJson: { personStop: { requestedAt: pressedAt, userId: channelUser }, queuedSteeringAcknowledgements: Object.fromEntries(
        [a, b].map(p => [p.comment.id, { status: "acknowledged", queueId: p.action.id, turnId: randomUUID(), acknowledgedAt: pressedAt }])) } })
      .where(eq(heartbeatRuns.id, run!.id));
    // The production inbound owner; only its live chat authority (endpoint, conversation, delivery) is this fixture's.
    const owner = createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        const [issue] = await tx.select().from(issues).where(eq(issues.id, task!.id)).for("update");
        const [current] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId!));
        return { issue: issue!, endpoint: endpoint!, conversation: conversation!, delivery: current!, resource: null };
      },
      attachmentOmissionDetail: () => null,
      isExternalActionAuthorizationChange: error =>
        (error as { details?: { code?: string } }).details?.code === "chat_action_authorization_changed",
      redactError: error => String(error), fetchImpl: async () => { throw new Error("unused"); }, heartbeat,
    } as Parameters<typeof createInboundWakeups>[1]);
    return { companyId, agentId, channelUser, task: task!, run: run!, conversation: conversation!, a, b, owner, push };
  }

  it("gives each handed-back push its own chat receipt again, and runs each once in order with its own request", async () => {
    const f = await steeredGitHubReview();
    try {
      const runRow = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0]!;
      const receipt = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
      // Pi's interrupt ends the turn and hands back both steered pushes (pi_stop_returned_input).
      const handBack = async () => settleProviderReturnedStopInput(db, await runRow(), [f.a.comment.id, f.b.comment.id]);
      await handBack();

      const stop = (await runRow()).resultJson as Record<string, Record<string, unknown> | undefined>;
      expect((stop.personStop?.returned as string[] | undefined) ?? [], "neither push goes to the stopper's input box")
        .not.toEqual(expect.arrayContaining([f.a.comment.id]));
      for (const push of [f.a, f.b]) {
        const row = await receipt(push.action.id);
        // Back on its own receipt: the chat inbound delivery's id, key, conversation, provider and source, waiting again.
        expect(row, "the push waits again on its own chat receipt").toMatchObject({ status: "deferred_issue_execution", runId: null,
          finishedAt: null, reason: "External chat message received", payload: { steeredWakeReleasedFromRun: f.run.id,
            _paperclipWakeContext: { source: "chat:github", chatConversationId: f.conversation.id, wakeCommentId: push.comment.id } } });
        expect(row.idempotencyKey).toMatch(/^chat-inbound:/);
        expect((row.payload as Record<string, unknown>).githubSteering, "no longer steered into the stopped run").toBeUndefined();
        expect(stop.steeredWakeReleases?.[push.comment.id], "the stopped run records the release").toMatchObject({ wakeId: push.action.id });
      }
      const copies = async (commentId: string) => (await db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.companyId, f.companyId))).filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));
      expect(await copies(f.a.comment.id), "no second, plain wake for the push").toHaveLength(1);
      // A replay of the same hand-back adds nothing.
      await handBack();
      expect(await copies(f.b.comment.id)).toHaveLength(1);

      // The stopped run ends. It does not count the handed-back pushes as delivered to it.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.task.id));
      expect([...await deliveredQueuedCommentIds(db, { companyId: f.companyId, issueId: f.task.id, agentId: f.agentId,
        commentIds: [f.a.comment.id, f.b.comment.id] })], "the stopped run delivered neither push").toEqual([]);

      const successors = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
        .filter(run => run.id !== f.run.id && run.status !== "cancelled");
      const carrying = async (commentId: string) => (await successors()).filter(run =>
        ((run.contextSnapshot as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []).includes(commentId));
      const promote = async () => {
        for (let pass = 0; pass < 3; pass += 1) {
          await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
          await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
            .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
          await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        }
      };
      // Promotion. Each released receipt is hinted on its own, in no set order: B's hint can be served first. It waits
      // while A, saved before it and released by the same Stop, still waits.
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: f.b.action.id });
      expect(await carrying(f.b.comment.id), "push B does not take the turn ahead of push A").toEqual([]);
      expect(await receipt(f.b.action.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      // The chat's own owner admits the older push first, on its own run with its own request and source.
      await promote();
      const first = await carrying(f.a.comment.id);
      expect(first, "push A gets one run").toHaveLength(1);
      expect(first[0]!.contextSnapshot).toMatchObject({ source: "chat:github", chatConversationId: f.conversation.id,
        wakeCommentId: f.a.comment.id });
      // First-turn claim: push B is a chat request, so it does not join A's run (it would be counted delivered with A's stale head).
      expect(await carrying(f.b.comment.id), "push B does not ride on push A's run").toEqual([]);
      expect(await receipt(f.b.action.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });

      // Release: A's run ends; B is admitted on its own run, bound to the newest push.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first[0]!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.task.id));
      await promote();
      const second = await carrying(f.b.comment.id);
      expect(second, "push B gets one run").toHaveLength(1);
      expect(second[0]!.contextSnapshot).toMatchObject({ source: "chat:github", chatConversationId: f.conversation.id,
        wakeCommentId: f.b.comment.id });
      await promote();
      expect(await carrying(f.a.comment.id), "push A is delivered exactly once").toHaveLength(1);
      expect(await carrying(f.b.comment.id), "push B is delivered exactly once").toHaveLength(1);
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);

  type Review = Awaited<ReturnType<typeof steeredGitHubReview>>;
  const reviewRun = async (f: Review) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0]!;
  const wakeRow = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
  const copiesOf = async (f: Review, commentId: string) => (await db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId))).filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId));
  const successorRuns = async (f: Review) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.run.id && run.status !== "cancelled")
    .sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime() || x.id.localeCompare(y.id));
  const wakeCommentIdsOf = (run: { contextSnapshot: unknown }) =>
    ((run.contextSnapshot as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []) as string[];
  /** The production promotion: the stranded sweep (the chat owner's recovery sweep) and the deferred-receipt resume. */
  const promoteAll = async (f: Review) => {
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  };
  /** An earlier run of the task that fell before its turn. Both pushes came to the running review after it, and its wake still names them. */
  const fallenRun = async (f: Review) => {
    const { companyId, agentId, task } = f, at = new Date(Date.now() - 600_000), id = randomUUID();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", status: "failed", runId: id, createdAt: at, requestedAt: at, finishedAt: at,
      payload: { issueId: task.id, _paperclipWakeContext: { issueId: task.id, wakeCommentIds: [f.a.comment.id, f.b.comment.id] } } }).returning();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId: task.id, nativeIssueId: task.id, scopeKind: "issue", status: "failed", runtimeMode: "native",
      wakeupRequestId: wake!.id, createdAt: at, finishedAt: at, contextSnapshot: { issueId: task.id } });
    return id;
  };
  /** A run ends and lets the task go (run admission is closed here, so the test ends each admitted run itself). */
  const endRun = async (f: Review, runId: string) => {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, runId)));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(and(eq(issues.companyId, f.companyId), eq(issues.id, f.task.id)));
  };

  it("gives a push a person's Steer took back to its own chat receipt, which the provider's ACK names", async () => {
    // A person's Steer cancels the push's chat receipt once the provider ACKs it; it is not coalesced into the run.
    const f = await steeredGitHubReview({ steer: "manual" });
    try {
      const handBack = async () => settleProviderReturnedStopInput(db, await reviewRun(f), [f.a.comment.id, f.b.comment.id]);
      await handBack();
      const result = (await reviewRun(f)).resultJson as Record<string, Record<string, unknown> | undefined>;
      for (const push of [f.a, f.b]) {
        expect(await wakeRow(push.action.id), "the push waits again on its own chat receipt").toMatchObject({
          status: "deferred_issue_execution", runId: null, finishedAt: null, payload: { steeredWakeReleasedFromRun: f.run.id,
            _paperclipWakeContext: { source: "chat:github", chatConversationId: f.conversation.id, wakeCommentId: push.comment.id } } });
        expect(result.steeredWakeReleases?.[push.comment.id], "the stopped run records the release").toMatchObject({ wakeId: push.action.id });
        const copies = await copiesOf(f, push.comment.id);
        expect(copies.map(wake => wake.id), "no plain wake without the conversation's identity").toEqual([push.action.id]);
      }
      await handBack();
      expect((await copiesOf(f, f.b.comment.id)).map(wake => wake.id), "a replay adds nothing").toEqual([f.b.action.id]);
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);

  it("keeps a board follow-up sent during the Stop off a handed-back push's receipt, so it is not left behind", async () => {
    const f = await steeredGitHubReview();
    try {
      await settleProviderReturnedStopInput(db, await reviewRun(f), [f.a.comment.id, f.b.comment.id]);
      // While the stopped run still holds the task, the person adds a follow-up on the board: the issue comment route's wake.
      const at = new Date();
      const [followUp] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
        authorUserId: f.channelUser, body: "Also look at the error handling.", createdAt: at, updatedAt: at }).returning();
      await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.task.id, commentId: followUp!.id, mutation: "comment" },
        requestedByActorType: "user", requestedByActorId: f.channelUser,
        contextSnapshot: { issueId: f.task.id, taskId: f.task.id, commentId: followUp!.id, wakeCommentId: followUp!.id,
          source: "issue.comment", wakeReason: "issue_commented" } });
      for (const push of [f.a, f.b]) {
        expect(queuedCommentIdsFromWakePayload((await wakeRow(push.action.id)).payload), "the push's receipt holds only its own request")
          .toEqual([push.comment.id]);
      }
      const holders = await copiesOf(f, followUp!.id);
      expect(holders, "the follow-up waits on a wake of its own").toHaveLength(1);
      expect([f.a.action.id, f.b.action.id]).not.toContain(holders[0]!.id);

      // The stopped run ends; every request is delivered once: A, B and the follow-up.
      await endRun(f, f.run.id);
      const seen = new Map<string, number>();
      for (let round = 0; round < 4; round += 1) {
        await promoteAll(f);
        for (const run of await successorRuns(f)) {
          if (run.status === "succeeded") continue;
          for (const id of wakeCommentIdsOf(run)) seen.set(id, (seen.get(id) ?? 0) + 1);
          await endRun(f, run.id);
        }
      }
      expect(seen.get(followUp!.id), "the follow-up is delivered once").toBe(1);
      expect(seen.get(f.a.comment.id), "push A is delivered once").toBe(1);
      expect(seen.get(f.b.comment.id), "push B is delivered once").toBe(1);
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);

  it("admits each handed-back push on its own when the review task has closed, apart from another sender's request", async () => {
    const f = await steeredGitHubReview();
    try {
      // Another sender's request on the same pull request, not steered: it still waits on its own receipt.
      const c = await f.push("C", new Date(Date.now() - 5_000), "waiting");
      await settleProviderReturnedStopInput(db, await reviewRun(f), [f.a.comment.id, f.b.comment.id]);
      // The stopped run ends and the review task is closed: closed-task recovery admits the waiting receipts (one-hour window).
      await endRun(f, f.run.id);
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.task.id));
      const pushes = [f.a.comment.id, f.b.comment.id, c.comment.id];
      const order: string[] = [];
      for (let round = 0; round < 4; round += 1) {
        await promoteAll(f);
        for (const run of await successorRuns(f)) {
          if (run.status === "succeeded") continue;
          const carried = wakeCommentIdsOf(run).filter(id => pushes.includes(id));
          expect(carried, "a run carries one request: a handed-back push never rides under another's").toHaveLength(1);
          order.push(carried[0]!);
          await endRun(f, run.id);
        }
      }
      expect([...order].sort(), "each request is delivered once").toEqual([...pushes].sort());
      expect(order.indexOf(f.a.comment.id), "push A before push B").toBeLessThan(order.indexOf(f.b.comment.id));
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);

  // The watchdog cancelled a review that hung. Pi had acknowledged both pushes and read neither, and a hung provider hands
  // nothing back: only the run's own record says what it never read.
  it.each([
    ["steered on their own receipts", "stalled_stop_unsettled"],
    ["steered on their own receipts, with another hold of the board in place", "native_continuation_requires_reconciliation"],
    ["merged into one receipt that a person steered", "stalled_stop_unsettled"],
    ["steered on their own receipts, after a run that fell before its turn", "stalled_stop_unsettled"],
  ])("gives pushes that a stalled review never read back to their own chat receipts: %s", async (how, cause) => {
    const merged = how.startsWith("merged"), f = await steeredGitHubReview(merged ? { steer: "manual" } : {});
    try {
      const { companyId, agentId, task, run, a, b } = f, runId = run.id, turnId = randomUUID(), at = new Date().toISOString();
      const fell = how.includes("after a run that fell") ? await fallenRun(f) : null;
      const ofRun = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)), ofTask = and(eq(issues.companyId, companyId), eq(issues.id, task.id));
      const ofWake = (id: string) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, id));
      if (merged) {
        // Push B's receipt was merged into push A's while both waited. The ACK of the steer names that one receipt for both.
        await db.update(agentWakeupRequests).set({ status: "coalesced", payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ coalescedIntoWakeupRequestId: a.action.id })}::jsonb` })
          .where(ofWake(b.action.id));
        await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, ${`{queuedSteeringAcknowledgements,${b.comment.id},queueId}`}, ${JSON.stringify(a.action.id)}::jsonb)` })
          .where(ofRun);
      }
      await db.insert(heartbeatRunEvents).values([a, b].map((push, index) => ({ companyId, agentId, runId, seq: index + 1, eventType: "item.completed",
        sourceEventId: randomUUID(), payload: { prpEvent: { turnId, itemId: `${turnId}:steer:${push.comment.id}`, payload: { kind: "steering_acknowledgement" } } } })));
      await db.insert(nativeRunFinalizations).values({ companyId, runId, issueId: task.id, phase: "observed" });
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "run_stalled", finishedAt: new Date(), resultJson: sql`(${heartbeatRuns.resultJson} - 'personStop')
        || ${JSON.stringify({ stallTurnStop: { turnId, requestedAt: at, lastProgressAt: at, limitMs: 1_800_000, secondInARow: false, cancelAttempts: [at],
          settlement: { settled: true, at }, nextCheckAt: at } })}::jsonb` }).where(ofRun);
      await db.update(issues).set({ status: "blocked", executionRunId: null, executionLockedAt: null }).where(ofTask);
      const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: task.id, kind: "active_run_watchdog", ownerType: "board",
        returnOwnerAgentId: agentId, cause, fingerprint: `hold:${runId}`, status: "active", nextAction: "Look at the run.", evidence: { runId } }).returning();

      for (let pass = 0; pass < 2; pass += 1) await settleStalledHold(db, { companyId, runId }); // Every step is safe to repeat.
      const { steeredWakeReleases } = (await db.select().from(heartbeatRuns).where(ofRun))[0]!.resultJson as { steeredWakeReleases?: Record<string, unknown> };
      for (const push of [a, b]) {
        expect((await db.select().from(agentWakeupRequests).where(ofWake(push.action.id)))[0], "the push waits again on its own chat receipt").toMatchObject({ status: "deferred_issue_execution", runId: null,
          finishedAt: null, payload: { steeredWakeReleasedFromRun: runId, _paperclipWakeContext: { source: "chat:github", chatConversationId: f.conversation.id,
            wakeCommentId: push.comment.id } } });
        expect(steeredWakeReleases?.[push.comment.id], "the stopped run records the release").toMatchObject({ wakeId: push.action.id });
        expect((await copiesOf(f, push.comment.id)).filter(wake => !fell || wake.runId !== fell).map(wake => wake.id), "and waits nowhere else").toEqual([push.action.id]);
      }
      // While the hold stands no push starts a run. When it is over, the chat's own owner admits each of them once, in order.
      await promoteAll(f);
      expect((await successorRuns(f)).filter(next => next.id !== fell)).toEqual([]);
      await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold!.id)));
      await db.update(issues).set({ status: "todo" }).where(ofTask);
      const order: string[] = [];
      for (let round = 0; round < 3; round += 1) {
        await promoteAll(f);
        for (const next of await successorRuns(f)) {
          if (next.status === "succeeded" || next.id === fell) continue;
          order.push(...wakeCommentIdsOf(next));
          await endRun(f, next.id);
        }
      }
      expect(order, "each push gets its own run, once and in order").toEqual([a.comment.id, b.comment.id]);
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);

  it("gives pushes that Pi handed back on a stall's interrupt to their own chat receipts, also after a run that fell before its turn", async () => {
    const f = await steeredGitHubReview();
    try {
      await fallenRun(f);
      const { companyId, run, a, b } = f, at = new Date().toISOString(), ofRun = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id));
      await db.update(heartbeatRuns).set({ resultJson: sql`(${heartbeatRuns.resultJson} - 'personStop') || ${JSON.stringify({ stallTurnStop: { turnId: randomUUID(), requestedAt: at,
        lastProgressAt: at, limitMs: 1_800_000, secondInARow: false, interrupt: { state: "acknowledged", at }, nextCheckAt: at } })}::jsonb` }).where(ofRun);
      const [stalled] = await db.select().from(heartbeatRuns).where(ofRun);
      for (let pass = 0; pass < 2; pass += 1) await settleProviderReturnedStopInput(db, stalled!, [a.comment.id, b.comment.id]);
      for (const push of [a, b]) expect((await copiesOf(f, push.comment.id)).filter(wake => wake.status === "deferred_issue_execution" && !wake.runId).map(wake => wake.id),
        "the push waits again, on its own chat receipt alone").toEqual([push.action.id]);
    } finally { f.owner.unregisterDeferredWakeOwner(); }
  }, 120_000);
});
