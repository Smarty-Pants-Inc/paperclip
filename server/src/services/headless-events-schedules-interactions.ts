import { randomUUID } from "node:crypto";
import { emitChatStartedIfFirstOwnerTurn } from "./product-telemetry.js";
import { and, asc, desc, eq, inArray, isNull, ne, sql, type SQL } from "drizzle-orm";
import { z } from "zod";
import type { Db } from "@paperclipai/db";
import { credentialSafeTaskTitle } from "./task-title-secrets.js";
import {
  activityLog,
  agents,
  channels,
  companies,
  companyMemberships,
  heartbeatRuns,
  instanceUserRoles,
  issueComments,
  issues,
  issueQuestionResponseDeliveries,
  issueThreadInteractions,
  projects,
  scheduledBoardPosts,
} from "@paperclipai/db";
import {
  deriveAgentUrlKey,
  isUuidLike,
  normalizeChannelPath,
  OneLineAskSchema,
  OneLineConfirmSchema,
  parseDurationMs,
  ResolveInteractionInputSchema,
  SchedulePostSchema,
  splitMessageIntoTitleAndDescription,
  type AskUserQuestionsInteraction,
  type AskUserQuestionsPayload,
  type AskUserQuestionsResult,
  type BoardEventView,
  type DeploymentMode,
  type InteractionView,
  type IssueThreadInteractionPayload,
  type IssueThreadInteractionResult,
  type RequestConfirmationPayload,
  type RequestConfirmationResult,
  type SchemaBlock,
  type ScheduleView,
} from "@paperclipai/shared";
import { badRequest, conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { agentRunWritesRevoked } from "../agent-run-cancellation.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import {
  agentPeerAccess,
  authorizationDeniedDetails,
  authorizationService,
  issueReadSqlCondition,
  primaryAgentOwners,
  type AuthorizationActor,
  type AuthorizationDecision,
} from "./authorization.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { ensureChannel } from "./headless-channels.js";
import { heartbeatService } from "./heartbeat.js";
import { assertPublicPeerCommentSource, listIssueDependencyReadinessMap } from "./issues.js";
import { logger } from "../middleware/logger.js";
import {
  allowsUnchanneledScope,
  appendBoardEvent,
  assertCanonicalIssueAccessForActor,
  assertChannelAccess,
  assertIssueChannelScopeAccess,
  buildAuthActorFromHeadless,
  canAccessChannel,
  enforceHeadlessScopes,
  getLatestCompanyEventCursor,
  publishCommittedBoardEvent,
  resolveIssueByIdOrIdentifier,
  type DbOrTx,
  type HeadlessActorContext,
} from "./headless-common.js";
import { extractClaimToken, verifyClaimToken } from "./headless-task-queue.js";
import { cardHoldsUnsettledInput, cardMayReturnHeldInput, cardReturnsHeldInput, restoreHeldOnClosedCards } from "./steered-wake-release.js";
import { questionResponseDeliveryValues } from "./question-response-delivery.js";
export {
  eventMatchesFiltersAndAccess,
  filterBoardEventsBatchForSubscriber,
  getCurrentCompanyMaxEventSeq,
  parseBoardEventFilters,
  queryBoardEventsAfter,
  waitForBoardEvent,
  type BoardEventFilterInput,
  type IssueLabelCache,
  type IssueLabelSnapshot,
  type ParsedBoardEventFilters,
} from "./headless-board-event-stream.js";

const ISSUE_REF_RE = /^[A-Z][A-Z0-9]*-\d+$/i;

function isIssueReferenceTarget(target: string): boolean {
  const trimmed = target.trim();
  return isUuidLike(trimmed) || ISSUE_REF_RE.test(trimmed);
}

export { ResolveInteractionInputSchema };

function isChannelAllowedByScopes(
  actor: HeadlessActorContext,
  channelPath: string,
): boolean {
  try {
    enforceHeadlessScopes(actor, { channelPath });
    return true;
  } catch {
    return false;
  }
}

function serializeInteractionRow(
  row: typeof issueThreadInteractions.$inferSelect,
  identifier: string,
  cursor: string,
): InteractionView {
  const kind =
    row.kind === "request_confirmation"
      ? "request_confirmation"
      : "ask_user_questions";
  let prompt = row.title ?? "";
  let choices: string[] | undefined;

  if (kind === "ask_user_questions") {
    const payload = row.payload as AskUserQuestionsPayload;
    const firstQ = payload?.questions?.[0];
    if (firstQ?.prompt) {
      prompt = firstQ.prompt;
    }
    const optionLabels = (firstQ?.options ?? []).map((o) => o.label).filter(Boolean);
    if (optionLabels.length > 0) {
      choices = optionLabels;
    }
  } else {
    const payload = row.payload as RequestConfirmationPayload;
    if (payload?.prompt) {
      prompt = payload.prompt;
    }
  }

  let answer: string | null | undefined;
  let note: string | null | undefined;
  if (row.result) {
    if (kind === "ask_user_questions") {
      const res = row.result as AskUserQuestionsResult;
      answer = res.summaryMarkdown ?? res.answers?.[0]?.otherText ?? res.reason ?? null;
      note = res.reason ?? null;
    } else {
      const res = row.result as RequestConfirmationResult;
      note = res.reason ?? null;
    }
  }

  return {
    id: row.id,
    issueId: row.issueId,
    identifier,
    kind,
    status: row.status as InteractionView["status"],
    prompt,
    ...(choices ? { choices } : {}),
    resolverPolicy: row.effectiveResolverPolicy as InteractionView["resolverPolicy"],
    continuationPolicy: row.continuationPolicy,
    ...(answer !== undefined ? { answer } : {}),
    ...(note !== undefined ? { note } : {}),
    cursor,
    createdAt: row.createdAt.toISOString(),
    resolvedAt: row.resolvedAt ? row.resolvedAt.toISOString() : null,
  };
}

/** An occurrence refused at delivery: its activity reason code, which names nothing. */
const SCHEDULE_CONVERSATION_REFUSED = "conversation_write_refused";
/** An occurrence refused because its author no longer has the access that scheduling it needed: its reason code. */
const SCHEDULE_AUTHOR_ACCESS_LOST = "author_access_lost";
/** An occurrence whose author is gone (both author ids null, as when a purged agent's id is nulled): decided as nobody. */
const SCHEDULE_AUTHOR_MISSING = "author_missing";
/** The target an author sees for their own schedule into an issue they can no longer read. */
const UNREADABLE_SCHEDULE_TARGET = "(no longer visible)";
/** A post someone other than its author cancelled: its activity reason code, and the reason its author sees. */
const SCHEDULE_CANCELLED_BY_OTHER = "cancelled_by_other";
const SCHEDULE_CANCELLED_BY_OTHER_TEXT = "Cancelled by someone else.";

/** Plain words for a refusal reason, shown only to the schedule's author, never the target or its owner. */
function scheduleRefusalPlainReason(reason: string): string {
  switch (reason) {
    case SCHEDULE_AUTHOR_ACCESS_LOST:
      return "you no longer have access to where it was going";
    case SCHEDULE_CONVERSATION_REFUSED:
      return "you can no longer post in that conversation";
    case SCHEDULE_AUTHOR_MISSING:
      return "its author is no longer available";
    default:
      return "it could not be delivered";
  }
}

function scheduleRefusalReceiptText(reason: string): string {
  return `Your scheduled post was not sent: ${scheduleRefusalPlainReason(reason)}. Its schedule has ended.`;
}

function scheduleRefusalAgentMessage(scheduleId: string, reason: string): string {
  return `Your scheduled post was not sent. Schedule ${scheduleId} was refused (${reason}). Its schedule has ended.`;
}

function serializeScheduleRow(
  row: typeof scheduledBoardPosts.$inferSelect,
  cursor?: string,
  failureReason?: string | null,
): ScheduleView {
  return {
    id: row.id,
    companyId: row.companyId,
    target: row.target,
    message: row.message,
    nextRunAt: row.nextRunAt.toISOString(),
    intervalMs: row.intervalMs ?? null,
    untilAt: row.untilAt ? row.untilAt.toISOString() : null,
    post: row.postOnly,
    status: row.status,
    ...(failureReason ? { failureReason } : {}),
    ...(cursor ? { cursor } : {}),
    createdAt: row.createdAt.toISOString(),
  };
}

async function resolveAddresseeAgentId(
  dbOrTx: DbOrTx,
  companyId: string,
  agentRef: string,
): Promise<string> {
  const trimmed = agentRef.trim();
  if (isUuidLike(trimmed)) {
    const [row] = await dbOrTx
      .select({ id: agents.id })
      .from(agents)
      .where(
        and(
          eq(agents.companyId, companyId),
          eq(agents.id, trimmed),
          ne(agents.status, "terminated"),
        ),
      );
    if (!row) {
      throw notFound(`Agent '${agentRef}' not found`);
    }
    return row.id;
  }

  const companyAgents = await dbOrTx
    .select({ id: agents.id, name: agents.name })
    .from(agents)
    .where(and(eq(agents.companyId, companyId), ne(agents.status, "terminated")));

  const lower = trimmed.replace(/^@/, "").toLowerCase();
  const match = companyAgents.find(
    (a) =>
      a.name.trim().toLowerCase() === lower ||
      deriveAgentUrlKey(a.name, a.id).toLowerCase() === lower,
  );
  if (!match) {
    throw notFound(`Agent '${agentRef}' not found`);
  }
  return match.id;
}

export async function askOnIssue(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  headerToken?: string,
): Promise<InteractionView> {
  enforceHeadlessScopes(actor, { action: "interactions.create" });
  const input = OneLineAskSchema.parse(rawInput ?? {});
  const token = extractClaimToken(input.claimToken, headerToken);

  const committed = await db.transaction(async (tx) => {
    await tx.execute(
      sql`SELECT id FROM issues WHERE id = ${issueId} AND company_id = ${actor.companyId} FOR UPDATE`,
    );
    const [issue] = await tx
      .select()
      .from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, actor.companyId)));
    if (!issue) {
      throw notFound("Issue not found");
    }

    const { channel: targetChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    if (input.idempotencyKey) {
      const [existing] = await tx
        .select()
        .from(issueThreadInteractions)
        .where(
          and(
            eq(issueThreadInteractions.companyId, issue.companyId),
            eq(issueThreadInteractions.issueId, issue.id),
            eq(issueThreadInteractions.idempotencyKey, input.idempotencyKey),
          ),
        )
        .limit(1);
      if (existing) {
        const cursor = await getLatestCompanyEventCursor(tx, issue.companyId);
        return {
          events: [] as BoardEventView[],
          view: serializeInteractionRow(
            existing,
            issue.identifier ?? issue.id,
            cursor,
          ),
        };
      }
    }

    if ((actor.principalType === "agent" || actor.agentId !== null) && input.humanOnly === true) {
      throw unprocessable(
        "Agents cannot set humanOnly on ask_user_questions; omit humanOnly.",
        { code: "interaction_agent_human_only_disallowed" },
      );
    }

    if (issue.claimTokenHash !== null) {
      const epochMatches =
        input.claimEpoch === undefined || Number(issue.claimEpoch ?? 0) === input.claimEpoch;
      if (!token || !verifyClaimToken(issue.claimTokenHash, token) || !epochMatches) {
        throw conflict("claim_lost", {
          code: "claim_lost",
          currentEpoch: Number(issue.claimEpoch ?? 0),
          status: issue.status,
        });
      }
    } else if (token !== undefined) {
      throw conflict("claim_lost", {
        code: "claim_lost",
        currentEpoch: Number(issue.claimEpoch ?? 0),
        status: issue.status,
      });
    }

    const addresseeAgentId = input.agent
      ? await resolveAddresseeAgentId(tx, issue.companyId, input.agent)
      : null;

    const isClaimedPoolTask =
      issue.claimTokenHash !== null && issue.assigneeAgentId === null;
    const isUnassignedTask =
      issue.assigneeAgentId === null &&
      issue.assigneeUserId === null &&
      issue.status !== "backlog";
    const continuationPolicy =
      input.continuationPolicy ??
      (isClaimedPoolTask || isUnassignedTask ? "requeue_on_resolve" : "wake_assignee");
    const resolverPolicy = input.humanOnly ? "human_only" : "anyone";

    const payload: AskUserQuestionsPayload = {
      version: 1,
      title: null,
      questions: [
        {
          id: "q1",
          prompt: input.question,
          selectionMode: "single",
          required: true,
          allowOther: true,
          options: (input.choices ?? []).map((choice, idx) => ({
            id: `opt_${idx + 1}`,
            label: choice,
          })),
        },
      ],
    };

    const [comment] = await tx
      .insert(issueComments)
      .values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.question,
        authorType: actor.principalType === "agent" ? "agent" : "user",
        authorAgentId: actor.agentId ?? null,
        authorUserId: actor.agentId ? null : (actor.userId ?? null),
        actorProfile: actor.actorProfile ?? null,
      })
      .returning();

    const [interaction] = await tx
      .insert(issueThreadInteractions)
      .values({
        companyId: issue.companyId,
        issueId: issue.id,
        kind: "ask_user_questions",
        status: "pending",
        continuationPolicy,
        requestedResolverPolicy: resolverPolicy,
        effectiveResolverPolicy: resolverPolicy,
        resolverPolicyProvenance: "inherited",
        effectiveResolverPolicySource: "requested",
        idempotencyKey: input.idempotencyKey ?? null,
        sourceCommentId: comment!.id,
        title: input.question.slice(0, 140),
        createdByAgentId: actor.agentId ?? null,
        createdByUserId: actor.agentId ? null : (actor.userId ?? null),
        addresseeAgentId,
        payload: payload as IssueThreadInteractionPayload,
      })
      .returning();

    const now = new Date();
    if (isClaimedPoolTask) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, issue.id);
      await tx
        .update(issues)
        .set({
          status: "blocked",
          blockedTransitionAt: now,
          claimEpoch: Number(issue.claimEpoch ?? 0) + 1,
          claimTokenHash: null,
          claimLeasedAt: null,
          claimLeaseExpiresAt: null,
          claimHolderAgentId: null,
          claimHolderUserId: null,
          claimHolderProfile: null,
          claimAttemptCount: Math.max(0, (issue.claimAttemptCount ?? 0) - 1),
          updatedAt: now,
        })
        .where(eq(issues.id, issue.id));
    } else if (issue.status !== "blocked") {
      await tx
        .update(issues)
        .set({
          status: "blocked",
          blockedTransitionAt: now,
          updatedAt: now,
        })
        .where(eq(issues.id, issue.id));
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      actorType: actor.principalType === "agent" ? "agent" : "user",
      actorId:
        actor.principalType === "agent"
          ? actor.agentId ?? "unknown-agent"
          : actor.userId ?? "board",
      agentId: actor.agentId ?? null,
      responsibleUserId: actor.responsibleUserId ?? null,
      action: "issue.thread_interaction_created",
      entityType: "issue",
      entityId: issue.id,
      details: {
        interactionId: interaction!.id,
        kind: interaction!.kind,
        resolverPolicy,
        continuationPolicy,
      },
    });

    const events: BoardEventView[] = [];
    const createdEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "interaction.created",
      channelId: issue.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: issue.id,
      identifier: issue.identifier ?? issue.id,
      actor,
      payload: {
        interactionId: interaction!.id,
        kind: "ask_user_questions",
        resolverPolicy,
        continuationPolicy,
        question: input.question,
      },
    });
    events.push(createdEvent);

    const blockedEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.blocked",
      channelId: issue.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: issue.id,
      identifier: issue.identifier ?? issue.id,
      actor,
      payload: {
        reason: "awaiting_interaction",
        interactionId: interaction!.id,
      },
    });
    events.push(blockedEvent);

    return {
      events,
      view: serializeInteractionRow(
        interaction!,
        issue.identifier ?? issue.id,
        blockedEvent.cursor,
      ),
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }
  return committed.view;
}

export async function confirmOnIssue(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  headerToken?: string,
): Promise<InteractionView> {
  enforceHeadlessScopes(actor, { action: "interactions.create" });
  const input = OneLineConfirmSchema.parse(rawInput ?? {});
  const token = extractClaimToken(input.claimToken, headerToken);

  const committed = await db.transaction(async (tx) => {
    await tx.execute(
      sql`SELECT id FROM issues WHERE id = ${issueId} AND company_id = ${actor.companyId} FOR UPDATE`,
    );
    const [issue] = await tx
      .select()
      .from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, actor.companyId)));
    if (!issue) {
      throw notFound("Issue not found");
    }

    const { channel: targetChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    if (input.idempotencyKey) {
      const [existing] = await tx
        .select()
        .from(issueThreadInteractions)
        .where(
          and(
            eq(issueThreadInteractions.companyId, issue.companyId),
            eq(issueThreadInteractions.issueId, issue.id),
            eq(issueThreadInteractions.idempotencyKey, input.idempotencyKey),
          ),
        )
        .limit(1);
      if (existing) {
        const cursor = await getLatestCompanyEventCursor(tx, issue.companyId);
        return {
          events: [] as BoardEventView[],
          view: serializeInteractionRow(
            existing,
            issue.identifier ?? issue.id,
            cursor,
          ),
        };
      }
    }

    if (issue.claimTokenHash !== null) {
      const epochMatches =
        input.claimEpoch === undefined || Number(issue.claimEpoch ?? 0) === input.claimEpoch;
      if (!token || !verifyClaimToken(issue.claimTokenHash, token) || !epochMatches) {
        throw conflict("claim_lost", {
          code: "claim_lost",
          currentEpoch: Number(issue.claimEpoch ?? 0),
          status: issue.status,
        });
      }
    } else if (token !== undefined) {
      throw conflict("claim_lost", {
        code: "claim_lost",
        currentEpoch: Number(issue.claimEpoch ?? 0),
        status: issue.status,
      });
    }

    const isClaimedPoolTask =
      issue.claimTokenHash !== null && issue.assigneeAgentId === null;
    const isUnassignedTask =
      issue.assigneeAgentId === null &&
      issue.assigneeUserId === null &&
      issue.status !== "backlog";
    const continuationPolicy =
      input.continuationPolicy ??
      (input.wakeOnAccept
        ? "wake_assignee_on_accept"
        : isClaimedPoolTask || isUnassignedTask
          ? "requeue_on_resolve"
          : "wake_assignee");
    const resolverPolicy = input.humanOnly ? "human_only" : "anyone";

    const payload: RequestConfirmationPayload = {
      version: 1,
      prompt: input.prompt,
      allowDeclineReason: true,
    };

    const [comment] = await tx
      .insert(issueComments)
      .values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.prompt,
        authorType: actor.principalType === "agent" ? "agent" : "user",
        authorAgentId: actor.agentId ?? null,
        authorUserId: actor.agentId ? null : (actor.userId ?? null),
        actorProfile: actor.actorProfile ?? null,
      })
      .returning();

    const [interaction] = await tx
      .insert(issueThreadInteractions)
      .values({
        companyId: issue.companyId,
        issueId: issue.id,
        kind: "request_confirmation",
        status: "pending",
        continuationPolicy,
        requestedResolverPolicy: resolverPolicy,
        effectiveResolverPolicy: resolverPolicy,
        resolverPolicyProvenance: "inherited",
        effectiveResolverPolicySource: "requested",
        idempotencyKey: input.idempotencyKey ?? null,
        sourceCommentId: comment!.id,
        title: input.prompt.slice(0, 140),
        createdByAgentId: actor.agentId ?? null,
        createdByUserId: actor.agentId ? null : (actor.userId ?? null),
        payload: payload as IssueThreadInteractionPayload,
      })
      .returning();

    const now = new Date();
    if (isClaimedPoolTask) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, issue.id);
      await tx
        .update(issues)
        .set({
          status: "blocked",
          blockedTransitionAt: now,
          claimEpoch: Number(issue.claimEpoch ?? 0) + 1,
          claimTokenHash: null,
          claimLeasedAt: null,
          claimLeaseExpiresAt: null,
          claimHolderAgentId: null,
          claimHolderUserId: null,
          claimHolderProfile: null,
          claimAttemptCount: Math.max(0, (issue.claimAttemptCount ?? 0) - 1),
          updatedAt: now,
        })
        .where(eq(issues.id, issue.id));
    } else if (issue.status !== "blocked") {
      await tx
        .update(issues)
        .set({
          status: "blocked",
          blockedTransitionAt: now,
          updatedAt: now,
        })
        .where(eq(issues.id, issue.id));
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      actorType: actor.principalType === "agent" ? "agent" : "user",
      actorId:
        actor.principalType === "agent"
          ? actor.agentId ?? "unknown-agent"
          : actor.userId ?? "board",
      agentId: actor.agentId ?? null,
      responsibleUserId: actor.responsibleUserId ?? null,
      action: "issue.thread_interaction_created",
      entityType: "issue",
      entityId: issue.id,
      details: {
        interactionId: interaction!.id,
        kind: interaction!.kind,
        resolverPolicy,
        continuationPolicy,
      },
    });

    const events: BoardEventView[] = [];
    const createdEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "interaction.created",
      channelId: issue.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: issue.id,
      identifier: issue.identifier ?? issue.id,
      actor,
      payload: {
        interactionId: interaction!.id,
        kind: "request_confirmation",
        resolverPolicy,
        continuationPolicy,
        prompt: input.prompt,
      },
    });
    events.push(createdEvent);

    const blockedEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.blocked",
      channelId: issue.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: issue.id,
      identifier: issue.identifier ?? issue.id,
      actor,
      payload: {
        reason: "awaiting_confirmation",
        interactionId: interaction!.id,
      },
    });
    events.push(blockedEvent);

    return {
      events,
      view: serializeInteractionRow(
        interaction!,
        issue.identifier ?? issue.id,
        blockedEvent.cursor,
      ),
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }
  return committed.view;
}

async function resolveInteractionOnIssue(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  decision: "approve" | "reject",
  opts: {
    onWakeAssignee?: (input: {
      companyId: string;
      issueId: string;
      assigneeAgentId: string;
      interactionId: string;
      interactionKind: string;
      interactionStatus: string;
      sourceCommentId: string | null;
      actor: HeadlessActorContext;
    }) => Promise<void>;
  } = {},
): Promise<InteractionView> {
  enforceHeadlessScopes(actor, { action: "interactions.resolve" });
  const input = ResolveInteractionInputSchema.parse(rawInput ?? {});

  const committed = await db.transaction(async (tx) => {
    await tx.execute(
      sql`SELECT id FROM issues WHERE id = ${issueId} AND company_id = ${actor.companyId} FOR UPDATE`,
    );
    const [issue] = await tx
      .select()
      .from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, actor.companyId)));
    if (!issue) {
      throw notFound("Issue not found");
    }

    const { channel: targetChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    let interaction: typeof issueThreadInteractions.$inferSelect | undefined;
    if (input.interactionId) {
      [interaction] = await tx
        .select()
        .from(issueThreadInteractions)
        .where(
          and(
            eq(issueThreadInteractions.companyId, issue.companyId),
            eq(issueThreadInteractions.issueId, issue.id),
            eq(issueThreadInteractions.id, input.interactionId),
          ),
        );
      if (!interaction) {
        throw notFound("Interaction not found");
      }
      if (interaction.status !== "pending") {
        throw conflict("Interaction is already resolved", {
          code: "interaction_already_resolved",
          status: interaction.status,
        });
      }
    } else {
      [interaction] = await tx
        .select()
        .from(issueThreadInteractions)
        .where(
          and(
            eq(issueThreadInteractions.companyId, issue.companyId),
            eq(issueThreadInteractions.issueId, issue.id),
            eq(issueThreadInteractions.status, "pending"),
          ),
        )
        .orderBy(desc(issueThreadInteractions.createdAt))
        .limit(1);
      if (!interaction) {
        throw notFound("No pending interaction found on issue");
      }
    }

    if (
      interaction.kind !== "ask_user_questions" &&
      interaction.kind !== "request_confirmation"
    ) {
      throw unprocessable(
        `One-line ${decision} only supports questions and confirmation requests (got '${interaction.kind}')`,
      );
    }

    const rawPayload =
      interaction.payload && typeof interaction.payload === "object"
        ? (interaction.payload as unknown as Record<string, unknown>)
        : {};
    const isGovernedAction =
      interaction.kind === "request_confirmation" &&
      (rawPayload.toolAction !== undefined || rawPayload.secretProposal !== undefined);

    if (
      isGovernedAction ||
      (interaction.effectiveResolverPolicy === "human_only" &&
        actor.principalType === "agent")
    ) {
      throw forbidden("This interaction requires a human resolver", {
        code: "human_resolver_required",
      });
    }

    if (interaction.addresseeUserId) {
      if (actor.agentId || !actor.userId || actor.userId !== interaction.addresseeUserId) {
        throw forbidden("Only the addressed user may resolve this interaction", {
          code: "interaction_addressee_mismatch",
        });
      }
    }
    if (interaction.addresseeAgentId && actor.agentId) {
      if (actor.agentId !== interaction.addresseeAgentId) {
        throw forbidden("Only the addressed agent or a board user may resolve this interaction", {
          code: "interaction_addressee_mismatch",
        });
      }
    }

    if (interaction.effectiveResolverPolicy === "not_creator") {
      const sameAgent =
        actor.agentId && interaction.createdByAgentId === actor.agentId;
      const sameUser =
        !actor.agentId && actor.userId && interaction.createdByUserId === actor.userId;
      if (sameAgent || sameUser) {
        throw forbidden("Interaction creator cannot resolve their own request", {
          code: "creator_cannot_resolve",
        });
      }
    }

    const now = new Date();
    const isAsk = interaction.kind === "ask_user_questions";
    const nextStatus =
      decision === "approve" ? (isAsk ? "answered" : "accepted") : "rejected";

    const resolutionText =
      decision === "approve"
        ? input.answer ?? input.note ?? null
        : input.reason ?? input.note ?? null;

    let result: IssueThreadInteractionResult;
    if (isAsk) {
      const questions = Array.isArray((interaction.payload as AskUserQuestionsPayload)?.questions)
        ? (interaction.payload as AskUserQuestionsPayload).questions
        : [];
      if (decision === "approve" && questions.length > 1) {
        throw unprocessable(
          "Multi-question asks cannot be resolved with a single one-line answer; respond through /api/issues/:id/interactions/:interactionId/respond",
        );
      }
      const singleQuestionId = questions[0]?.id ?? "q1";
      result =
        decision === "approve"
          ? ({
              version: 1,
              answers: resolutionText
                ? [
                    {
                      questionId: singleQuestionId,
                      optionIds: [],
                      otherText: resolutionText,
                    },
                  ]
                : [],
              summaryMarkdown: resolutionText,
            } satisfies AskUserQuestionsResult)
          : ({
              version: 1,
              outcome: "skipped",
              reason: resolutionText,
              answers: [],
            } satisfies AskUserQuestionsResult);
    } else {
      result = ({
        version: 1,
        outcome: decision === "approve" ? "accepted" : "rejected",
        reason: resolutionText,
      } satisfies RequestConfirmationResult);
    }

    const commentBody =
      decision === "approve"
        ? resolutionText ?? "Approved"
        : resolutionText
          ? `Rejected: ${resolutionText}`
          : "Rejected";

    const [comment] = await tx
      .insert(issueComments)
      .values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: commentBody,
        authorType: actor.principalType === "agent" ? "agent" : "user",
        authorAgentId: actor.agentId ?? null,
        authorUserId: actor.agentId ? null : (actor.userId ?? null),
        actorProfile: actor.actorProfile ?? null,
      })
      .returning();

    const resultWithComment = {
      ...result,
      commentId: comment!.id,
    } as IssueThreadInteractionResult;

    const [updatedInteraction] = await tx
      .update(issueThreadInteractions)
      .set({
        status: nextStatus,
        result: resultWithComment,
        resolvedByAgentId: actor.agentId ?? null,
        resolvedByUserId: actor.agentId ? null : (actor.userId ?? null),
        resolvedAt: now,
        updatedAt: now,
      })
      .where(
        and(
          eq(issueThreadInteractions.id, interaction.id),
          eq(issueThreadInteractions.status, "pending"),
        ),
      )
      .returning();

    if (!updatedInteraction) {
      throw conflict("Interaction is already resolved", {
        code: "interaction_already_resolved",
      });
    }
    // In a chat, the owner's one-line answer or confirmation decision is a
    // chat turn. Skipping a question card is not, the same as cancelling it.
    if (!actor.agentId && !(isAsk && nextStatus === "rejected")) {
      await emitChatStartedIfFirstOwnerTurn(tx as unknown as Db, {
        issueId: issue.id,
        actor: { userId: actor.userId },
        commentIds: [comment!.id],
        interactionId: updatedInteraction.id,
      });
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      actorType: actor.principalType === "agent" ? "agent" : "user",
      actorId:
        actor.principalType === "agent"
          ? actor.agentId ?? "unknown-agent"
          : actor.userId ?? "board",
      agentId: actor.agentId ?? null,
      responsibleUserId: actor.responsibleUserId ?? null,
      action:
        decision === "approve"
          ? isAsk
            ? "issue.thread_interaction_answered"
            : "issue.thread_interaction_accepted"
          : "issue.thread_interaction_rejected",
      entityType: "issue",
      entityId: issue.id,
      details: {
        interactionId: updatedInteraction.id,
        kind: updatedInteraction.kind,
        status: nextStatus,
        decision,
      },
    });

    const events: BoardEventView[] = [];
    const resolvedEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "interaction.resolved",
      channelId: issue.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: issue.id,
      identifier: issue.identifier ?? issue.id,
      actor,
      payload: {
        interactionId: updatedInteraction.id,
        kind: updatedInteraction.kind,
        status: nextStatus,
        decision,
        ...(resolutionText ? { note: resolutionText } : {}),
      },
    });
    events.push(resolvedEvent);

    const policyAllowsRequeue =
      decision === "approve" &&
      interaction.continuationPolicy === "requeue_on_resolve";
    const policyAllowsAssigneeResume =
      Boolean(issue.assigneeAgentId) &&
      (interaction.continuationPolicy === "wake_assignee" ||
        (interaction.continuationPolicy === "wake_assignee_on_accept" &&
          decision === "approve"));

    let wakeAssigneeAgentId: string | null = null;
    if ((policyAllowsRequeue || policyAllowsAssigneeResume) && issue.status === "blocked") {
      const [otherPending] = await tx
        .select({ id: issueThreadInteractions.id })
        .from(issueThreadInteractions)
        .where(
          and(
            eq(issueThreadInteractions.companyId, issue.companyId),
            eq(issueThreadInteractions.issueId, issue.id),
            eq(issueThreadInteractions.status, "pending"),
          ),
        )
        .limit(1);

      const readiness = (
        await listIssueDependencyReadinessMap(
          tx as unknown as Db,
          issue.companyId,
          [issue.id],
          false,
        )
      ).get(issue.id);

      if (!otherPending && (!readiness || readiness.isDependencyReady)) {
        await tx
          .update(issues)
          .set({
            status: "todo",
            updatedAt: now,
          })
          .where(eq(issues.id, issue.id));

        events.push(
          await appendBoardEvent(tx, {
            companyId: issue.companyId,
            type: "task.unblocked",
            channelId: issue.channelId,
            channelPath: targetChannel?.path ?? null,
            issueId: issue.id,
            identifier: issue.identifier ?? issue.id,
            actor,
            payload: {
              interactionId: updatedInteraction.id,
              kvLabels: issue.kvLabels ?? {},
            },
          }),
        );
        events.push(
          await appendBoardEvent(tx, {
            companyId: issue.companyId,
            type: "task.ready",
            channelId: issue.channelId,
            channelPath: targetChannel?.path ?? null,
            issueId: issue.id,
            identifier: issue.identifier ?? issue.id,
            actor,
            payload: {
              interactionId: updatedInteraction.id,
              kvLabels: issue.kvLabels ?? {},
            },
          }),
        );
      }
    }

    if (policyAllowsAssigneeResume && issue.assigneeAgentId && issue.status !== "done" && issue.status !== "cancelled") {
      wakeAssigneeAgentId = issue.assigneeAgentId;
    }
    // A question declined here closes unanswered: input a chat turn held on it comes back once, in this transaction. Its
    // restored wake is then the agent's one wake for this close, so the later wake below is not made beside it.
    // A confirmation's accept or reject gives held input back too, and keeps its own wake: the agent learns the decision from it.
    const restoredHere = cardReturnsHeldInput(updatedInteraction)
      && (await restoreHeldOnClosedCards(tx as unknown as Db, { companyId: updatedInteraction.companyId, cardId: updatedInteraction.id })).length > 0;
    const heldInputRestored = restoredHere && cardMayReturnHeldInput(updatedInteraction);
    // A question its own chat turn held input on, answered here: the answer goes through the same durable delivery as the respond
    // route, whose wake is the one successor and carries what the card held (settleHeldOnAnswer). The later wake below is not made.
    const answerDelivered = isAsk && nextStatus === "answered" && Boolean(updatedInteraction.sourceRunId)
      && await cardHoldsUnsettledInput(tx as unknown as Db, { companyId: updatedInteraction.companyId, cardId: updatedInteraction.id,
        runId: updatedInteraction.sourceRunId! });
    if (answerDelivered) {
      await notifyDeliveryWork(tx as unknown as Db, DELIVERY_QUEUES.question);
      await tx.insert(issueQuestionResponseDeliveries)
        .values(questionResponseDeliveryValues(updatedInteraction as unknown as AskUserQuestionsInteraction));
    }

    const lastCursor = events[events.length - 1]!.cursor;
    return {
      events,
      wakeAssigneeAgentId: heldInputRestored || answerDelivered ? null : wakeAssigneeAgentId,
      interactionId: updatedInteraction.id,
      interactionKind: updatedInteraction.kind,
      interactionStatus: updatedInteraction.status,
      sourceCommentId: updatedInteraction.sourceCommentId ?? null,
      companyId: issue.companyId,
      issueId: issue.id,
      view: serializeInteractionRow(
        updatedInteraction,
        issue.identifier ?? issue.id,
        lastCursor,
      ),
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }
  if (committed.wakeAssigneeAgentId && opts.onWakeAssignee) {
    try {
      await opts.onWakeAssignee({
        companyId: committed.companyId,
        issueId: committed.issueId,
        assigneeAgentId: committed.wakeAssigneeAgentId,
        interactionId: committed.interactionId,
        interactionKind: committed.interactionKind,
        interactionStatus: committed.interactionStatus,
        sourceCommentId: committed.sourceCommentId,
        actor,
      });
    } catch (err) {
      logger.warn({ err, issueId: committed.issueId }, "Failed to wake assignee after interaction resolution");
    }
  }
  return committed.view;
}

export async function approveOnIssue(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  opts?: Parameters<typeof resolveInteractionOnIssue>[5],
): Promise<InteractionView> {
  return resolveInteractionOnIssue(db, issueId, actor, rawInput, "approve", opts);
}

export async function rejectOnIssue(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  opts?: Parameters<typeof resolveInteractionOnIssue>[5],
): Promise<InteractionView> {
  return resolveInteractionOnIssue(db, issueId, actor, rawInput, "reject", opts);
}

export async function createSchedule(
  db: Db,
  companyId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  opts: {
    authActor?: AuthorizationActor;
    /** Runs before any write with the target issue of a post to an issue; throws to refuse. */
    assertMayPostToIssue?: (issueId: string) => Promise<void>;
  } = {},
): Promise<ScheduleView> {
  const input = SchedulePostSchema.parse(rawInput ?? {});
  enforceHeadlessScopes(actor, { action: "schedules.create" });

  let intervalMs: number | null = null;
  if (input.every !== undefined) {
    try {
      intervalMs = parseDurationMs(input.every);
    } catch (err) {
      throw badRequest(err instanceof Error ? err.message : "Invalid 'every' duration");
    }
    if (intervalMs <= 0) {
      throw badRequest("'every' interval must be positive");
    }
  }

  let nextRunAt: Date;
  if (input.in !== undefined) {
    let delayMs: number;
    try {
      delayMs = parseDurationMs(input.in);
    } catch (err) {
      throw badRequest(err instanceof Error ? err.message : "Invalid 'in' duration");
    }
    nextRunAt = new Date(Date.now() + delayMs);
  } else if (input.at !== undefined) {
    const ms = Date.parse(input.at);
    if (!Number.isFinite(ms)) {
      throw badRequest(`Invalid 'at' timestamp "${input.at}"`);
    }
    nextRunAt = new Date(ms);
  } else {
    nextRunAt = new Date(Date.now() + intervalMs!);
  }

  let untilAt: Date | null = null;
  if (input.until !== undefined) {
    const ms = Date.parse(input.until);
    if (!Number.isFinite(ms)) {
      throw badRequest(`Invalid 'until' timestamp "${input.until}"`);
    }
    untilAt = new Date(ms);
  }

  const row = await db.transaction(async (tx) => {
    let targetChannelId: string | null = null;
    let targetIssueId: string | null = null;
    let peerRunId: string | null = null;
    let reminderForUserId: string | null = null;
    let normalizedTarget: string;

    if (isIssueReferenceTarget(input.target)) {
      const issue = await resolveIssueByIdOrIdentifier(tx, input.target, companyId);
      const effectiveAuthActor = opts.authActor ?? buildAuthActorFromHeadless(actor);
      await assertCanonicalIssueAccessForActor(
        tx,
        effectiveAuthActor,
        issue,
        "issue:comment",
      );
      await assertIssueChannelScopeAccess(tx, issue, actor);
      await opts.assertMayPostToIssue?.(issue.id);
      if (actor.agentId && issue.conversationAgentId && actor.agentId !== issue.conversationAgentId) {
        const owners = await primaryAgentOwners(tx, companyId, issue.conversationAgentId);
        if (owners.length) {
          if (!owners.some(owner => owner.userId === issue.conversationUserId)
              || effectiveAuthActor.agentId !== actor.agentId || !effectiveAuthActor.runId) {
            throw forbidden("A scheduled message to another primary agent requires the author's current run");
          }
          const [run] = await tx.select({ status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson,
            responsibleUserId: heartbeatRuns.responsibleUserId, nativeIssueId: heartbeatRuns.nativeIssueId,
            issueId: heartbeatRuns.issueId, context: heartbeatRuns.contextSnapshot })
            .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, effectiveAuthActor.runId),
              eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, actor.agentId))).for("share");
          if (run?.status !== "running" || agentRunWritesRevoked(run)) throw forbidden("The author run is no longer active");
          // Match a direct comment: only the authenticated run can establish whose reminder this is.
          if (run.responsibleUserId && run.responsibleUserId === issue.conversationUserId
              && (effectiveAuthActor.onBehalfOfUserId === undefined || effectiveAuthActor.onBehalfOfUserId === run.responsibleUserId)) {
            reminderForUserId = run.responsibleUserId;
          } else if (!await agentPeerAccess(tx, effectiveAuthActor, companyId, "contact")) {
            throw forbidden("This run cannot schedule a message in another person's primary chat");
          }
          await assertPublicPeerCommentSource(tx, companyId, run.nativeIssueId ?? run.issueId ?? run.context?.issueId ?? run.context?.taskId);
          peerRunId = effectiveAuthActor.runId;
        }
      }
      targetIssueId = issue.id;
      normalizedTarget = issue.identifier ?? issue.id;
    } else {
      let path: string;
      try {
        path = normalizeChannelPath(input.target, {
          allowSubtreePrefix: false,
        }).path;
      } catch (err) {
        throw badRequest(err instanceof Error ? err.message : "Invalid target channel");
      }
      enforceHeadlessScopes(actor, { channelPath: path });
      const ch = await ensureChannel(tx, companyId, actor, { path });
      targetChannelId = ch.id;
      normalizedTarget = ch.path;
    }

    await notifyDeliveryWork(tx, DELIVERY_QUEUES.scheduledBoardPosts, companyId);

    const [inserted] = await tx
      .insert(scheduledBoardPosts)
      .values({
        companyId,
        target: normalizedTarget,
        channelId: targetChannelId,
        issueId: targetIssueId,
        message: input.message,
        postOnly: Boolean(input.post),
        kvLabels: input.labels ?? {},
        schemaBlocks: (input.blocks ?? []) as SchemaBlock[],
        intervalMs,
        untilAt,
        nextRunAt,
        status: "scheduled",
        authorUserId: actor.agentId ? null : (actor.userId ?? null),
        authorAgentId: actor.agentId ?? null,
        authorProfile: actor.actorProfile ?? null,
      })
      .returning();

    await tx.insert(activityLog).values({
      companyId,
      actorType: actor.principalType === "agent" ? "agent" : "user",
      actorId:
        actor.principalType === "agent"
          ? actor.agentId ?? "unknown-agent"
          : actor.userId ?? "board",
      agentId: actor.agentId ?? null,
      responsibleUserId: reminderForUserId ?? actor.responsibleUserId ?? null,
      action: "schedule.created",
      runId: peerRunId,
      entityType: "scheduled_board_post",
      entityId: inserted!.id,
      details: {
        target: normalizedTarget,
        nextRunAt: nextRunAt.toISOString(),
        intervalMs,
        ...(reminderForUserId ? { forChatOwner: true } : {}),
        // The local board the deployment mode grants (never a stored id): its delivery-time access is that grant too.
        ...(actor.principalType === "local_trusted" ? { localTrusted: true } : {}),
      },
    });

    const cursor = await getLatestCompanyEventCursor(tx, companyId);
    return { row: inserted!, cursor };
  });

  return serializeScheduleRow(row.row, row.cursor);
}

// A single PATCH can change privacy and channel together. Never apply an earlier read decision to a later channel.
function scheduleIssueFields(readCondition: SQL<boolean>) {
  return {
    id: issues.id,
    channelId: issues.channelId,
    readable: sql<boolean>`case when ${readCondition} then true else false end`,
  };
}

// The masked receipt and cancellation by id are for the same human author, never an agent acting for them.
function isHumanScheduleAuthor(row: typeof scheduledBoardPosts.$inferSelect, actor: AuthorizationActor) {
  return actor.type === "board" && (actor.source === "session" || actor.source === "board_key")
    && !row.authorAgentId && row.authorUserId !== null && actor.userId === row.authorUserId;
}

export async function listSchedules(
  db: Db,
  companyId: string,
  actor: HeadlessActorContext,
  filters: { target?: string } = {},
  opts: { authActor?: AuthorizationActor } = {},
): Promise<ScheduleView[]> {
  enforceHeadlessScopes(actor, { action: "schedules.read" });
  const effectiveAuthActor = opts.authActor ?? buildAuthActorFromHeadless(actor);
  const readCondition = await issueReadSqlCondition(db, effectiveAuthActor);

  const conditions = [eq(scheduledBoardPosts.companyId, companyId)];
  if (filters.target?.trim()) {
    const trimmed = filters.target.trim();
    if (isIssueReferenceTarget(trimmed)) {
      const issue = await resolveIssueByIdOrIdentifier(db, trimmed, companyId);
      const [readable] = await db
        .select({ id: issues.id })
        .from(issues)
        .where(and(eq(issues.id, issue.id), readCondition))
        .limit(1);
      if (!readable) {
        throw notFound(`Issue '${trimmed}' not found`);
      }
      if (issue.channelId) {
        const [ch] = await db
          .select()
          .from(channels)
          .where(eq(channels.id, issue.channelId))
          .limit(1);
        if (ch) {
          await assertChannelAccess(db, ch, actor);
        }
      } else if (!allowsUnchanneledScope(actor)) {
        throw notFound(`Issue '${trimmed}' not found`);
      }
      conditions.push(eq(scheduledBoardPosts.issueId, issue.id));
    } else {
      const path = normalizeChannelPath(trimmed, {
        allowSubtreePrefix: false,
      }).path;
      conditions.push(eq(scheduledBoardPosts.target, path));
    }
  }

  const rows = await db
    .select()
    .from(scheduledBoardPosts)
    .where(and(...conditions))
    .orderBy(asc(scheduledBoardPosts.nextRunAt));

  const issueIds = Array.from(
    new Set(
      rows.map((r) => r.issueId).filter((id): id is string => Boolean(id)),
    ),
  );
  const targetIssueRows =
    issueIds.length > 0
      ? await db
          .select(scheduleIssueFields(readCondition))
          .from(issues)
          .where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds)))
      : [];
  const targetIssueMap = new Map(targetIssueRows.map((i) => [i.id, i]));

  const channelIds = Array.from(
    new Set([
      ...rows.map((r) => r.channelId).filter((id): id is string => Boolean(id)),
      ...targetIssueRows
        .map((i) => i.channelId)
        .filter((id): id is string => Boolean(id)),
    ]),
  );
  const channelRows =
    channelIds.length > 0
      ? await db
          .select()
          .from(channels)
          .where(inArray(channels.id, channelIds))
      : [];
  const channelMap = new Map(channelRows.map((c) => [c.id, c]));

  const failedIds = rows.filter((r) => r.status === "cancelled").map((r) => r.id);
  const failureReasons = new Map<string, string>();
  if (failedIds.length > 0) {
    const failures = await db
      .select({ entityId: activityLog.entityId, details: activityLog.details })
      .from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "scheduled_board_post"),
        eq(activityLog.action, "schedule.cancelled"), inArray(activityLog.entityId, failedIds)))
      .orderBy(asc(activityLog.createdAt));
    for (const failure of failures) {
      const details = failure.details as { reason?: unknown } | null;
      if (details?.reason === SCHEDULE_CANCELLED_BY_OTHER) failureReasons.set(failure.entityId, SCHEDULE_CANCELLED_BY_OTHER_TEXT);
    }
  }

  const visible: ScheduleView[] = [];
  for (const row of rows) {
    if (row.channelId) {
      const ch = channelMap.get(row.channelId);
      if (!ch) continue;
      if (!isChannelAllowedByScopes(actor, ch.path)) continue;
      if (!(await canAccessChannel(db, ch, actor))) continue;
    }
    if (row.issueId) {
      const targetIssue = targetIssueMap.get(row.issueId);
      if (!targetIssue) continue;
      // The actor's channel scope first, whether or not they can still read the target.
      if (targetIssue.channelId) {
        const issueChannel = channelMap.get(targetIssue.channelId);
        if (!issueChannel) continue;
        if (!isChannelAllowedByScopes(actor, issueChannel.path)) continue;
        if (!(await canAccessChannel(db, issueChannel, actor))) continue;
      } else if (!allowsUnchanneledScope(actor)) {
        continue;
      }
      if (!targetIssue.readable) {
        if (isHumanScheduleAuthor(row, effectiveAuthActor)) {
          visible.push({ ...serializeScheduleRow(row, undefined, failureReasons.get(row.id)), target: UNREADABLE_SCHEDULE_TARGET });
        }
        continue;
      }
    }
    visible.push(serializeScheduleRow(row, undefined, failureReasons.get(row.id)));
  }

  return visible;
}

export async function cancelSchedule(
  db: Db,
  companyId: string,
  actor: HeadlessActorContext,
  scheduleId: string,
  opts: { authActor?: AuthorizationActor } = {},
): Promise<{ cancelled: boolean }> {
  enforceHeadlessScopes(actor, { action: "schedules.cancel" });
  const effectiveAuthActor = opts.authActor ?? buildAuthActorFromHeadless(actor);

  await db.transaction(async (tx) => {
    const [row] = await tx
      .select()
      .from(scheduledBoardPosts)
      .where(
        and(
          eq(scheduledBoardPosts.id, scheduleId),
          eq(scheduledBoardPosts.companyId, companyId),
        ),
      );
    if (!row) {
      throw notFound("Schedule not found");
    }
    if (row.channelId) {
      const [ch] = await tx
        .select()
        .from(channels)
        .where(eq(channels.id, row.channelId));
      if (!ch) {
        throw notFound("Schedule not found");
      }
      await assertChannelAccess(tx, ch, actor);
    }
    let masked = false;
    let cancelledByOther = false;
    if (row.issueId) {
      const readCondition = await issueReadSqlCondition(tx, effectiveAuthActor);
      const [target] = await tx
        .select({
          ...scheduleIssueFields(readCondition),
          companyId: issues.companyId,
          conversationAgentId: issues.conversationAgentId,
          conversationUserId: issues.conversationUserId,
        })
        .from(issues)
        .where(and(eq(issues.id, row.issueId), eq(issues.companyId, companyId)));
      // The author can stop their own series without being able to read the issue. Channel scope still applies.
      if (!target || (!target.readable && !isHumanScheduleAuthor(row, effectiveAuthActor))) {
        throw notFound("Schedule not found");
      }
      masked = !target.readable;
      if (target.channelId) {
        const [ch] = await tx.select().from(channels).where(eq(channels.id, target.channelId));
        if (!ch || !isChannelAllowedByScopes(actor, ch.path) || !(await canAccessChannel(tx, ch, actor))) {
          throw notFound("Schedule not found");
        }
      } else if (!allowsUnchanneledScope(actor)) {
        throw notFound("Schedule not found");
      }

      const isAuthor = row.authorAgentId
        ? actor.agentId === row.authorAgentId
        : row.authorUserId !== null && !actor.agentId && actor.userId === row.authorUserId;
      if (target.conversationAgentId && !isAuthor) {
        const denial = await authorizationService(tx as unknown as Db).decidePrimaryConversationWrite(effectiveAuthActor, target);
        if (denial) throw forbidden(denial.explanation, authorizationDeniedDetails(denial));
        // Only a cancel that stops a scheduled post explains it to its author; re-cancelling a finished one does not.
        cancelledByOther = row.status === "scheduled";
      }
    }

    await notifyDeliveryWork(tx, DELIVERY_QUEUES.scheduledBoardPosts, companyId);

    await tx
      .update(scheduledBoardPosts)
      .set({
        status: "cancelled",
        updatedAt: new Date(),
      })
      .where(eq(scheduledBoardPosts.id, row.id));

    await tx.insert(activityLog).values({
      companyId,
      actorType: actor.principalType === "agent" ? "agent" : "user",
      actorId:
        actor.principalType === "agent"
          ? actor.agentId ?? "unknown-agent"
          : actor.userId ?? "board",
      agentId: actor.agentId ?? null,
      responsibleUserId: actor.responsibleUserId ?? null,
      action: "schedule.cancelled",
      entityType: "scheduled_board_post",
      entityId: row.id,
      details: {
        ...(masked ? {} : { target: row.target }),
        // A reason code only: company activity names no one and no conversation.
        ...(cancelledByOther ? { reason: SCHEDULE_CANCELLED_BY_OTHER } : {}),
      },
    });
  });

  return { cancelled: true };
}

export interface ScheduledPostWakeup {
  companyId: string;
  issueId: string;
  assigneeAgentId: string;
  scheduleId: string;
  commentId: string;
  authorType: "agent" | "user" | "system";
  authorAgentId: string | null;
  authorUserId: string | null;
}

/** The generic wake owed to an agent author when its series is refused. No target, owner or explanation. */
export interface ScheduledPostRefusalWakeup {
  companyId: string;
  agentId: string;
  scheduleId: string;
  reason: string;
  idempotencyKey: string;
  paperclipAgentMessage: { text: string };
}

/**
 * The denial, if any, for delivering one occurrence of a scheduled post into a person's chat with their primary agent,
 * decided as the post's author. A worker must have scheduled for this chat's person; peer contact
 * requires a current binding. The checked run that created the reminder may since have finished.
 */
async function scheduledPostConversationRefusal(
  tx: DbOrTx,
  row: typeof scheduledBoardPosts.$inferSelect,
  issue: { companyId: string; conversationAgentId: string | null; conversationUserId: string | null },
): Promise<AuthorizationDecision | null> {
  if (!issue.conversationAgentId) return null;
  if (!row.authorAgentId && row.authorUserId) {
    const actor: AuthorizationActor = { type: "board", userId: row.authorUserId, companyIds: [row.companyId], source: "session" };
    const authorization = authorizationService(tx as unknown as Db);
    return await authorization.decidePrimaryConversationWrite(actor, issue)
      ?? await authorization.decidePrimaryAgentControl({ actor, action: "issue:comment",
        companyId: issue.companyId, agentId: issue.conversationAgentId });
  }
  const owners = await primaryAgentOwners(tx, issue.companyId, issue.conversationAgentId);
  // A checked reminder must not become an ordinary post when the recipient changes
  // primary agents. Include all creation records so a duplicate cannot grant delivery.
  const created = row.authorAgentId && row.authorAgentId !== issue.conversationAgentId
    ? await tx.select({ actorType: activityLog.actorType, actorId: activityLog.actorId, runId: activityLog.runId,
        responsibleUserId: activityLog.responsibleUserId, details: activityLog.details })
      .from(activityLog).where(and(eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "scheduled_board_post"),
        eq(activityLog.entityId, row.id), eq(activityLog.action, "schedule.created"))).limit(2)
    : [];
  if (owners.length === 0 && created.length < 2 && !created[0]?.runId) return null;
  const ownersOwnChat = owners.some(owner => owner.userId === issue.conversationUserId);
  if (row.authorAgentId === issue.conversationAgentId && ownersOwnChat) return null;
  if (ownersOwnChat && row.authorAgentId && row.authorAgentId !== issue.conversationAgentId) {
    const proof = created.length === 1 ? created[0] : null;
    if (proof?.actorType === "agent" && proof.actorId === row.authorAgentId && proof.runId) {
      if (proof.details?.forChatOwner === true) {
        if (proof.responsibleUserId && proof.responsibleUserId === issue.conversationUserId) return null;
      } else if (await agentPeerAccess(tx, { type: "agent", companyId: row.companyId, agentId: row.authorAgentId }, issue.companyId, "contact")) {
        return null;
      }
    }
  }
  return { allowed: false, action: "issue:comment", reason: "deny_primary_agent_owner",
    explanation: "This post's author may not write in a person's chat with their primary agent, so it is not delivered." };
}

/**
 * Why the post's author may not have this occurrence delivered now, or null. Creation asks the same: for a person an
 * active membership (or instance admin), for an agent an agent of this company that is not terminated; then read and
 * comment on the issue, and its channel. No person is inferred for an agent: it is decided on its own grants. An
 * author with no ids at all (a purged agent's id is nulled) is nobody: it may write only an open target outside a
 * person's primary-agent chat, never a private issue or channel. The local board that the deployment mode grants (the
 * creation record says the request was that grant, and this deployment is not an authenticated one) is that grant now.
 */
async function scheduledPostAuthorAccessRefusal(
  tx: DbOrTx,
  row: typeof scheduledBoardPosts.$inferSelect,
  target: { issue: typeof issues.$inferSelect | null; channel: typeof channels.$inferSelect | null },
  deploymentMode: DeploymentMode | undefined,
): Promise<string | null> {
  const { issue } = target;
  let authActor: AuthorizationActor;
  let isAdmin = false;
  let channelActor: HeadlessActorContext;
  if (row.authorAgentId) {
    const [author] = await tx.select({ status: agents.status }).from(agents)
      .where(and(eq(agents.id, row.authorAgentId), eq(agents.companyId, row.companyId))).limit(1);
    if (!author || author.status === "terminated") return SCHEDULE_AUTHOR_ACCESS_LOST;
    authActor = { type: "agent", agentId: row.authorAgentId, companyId: row.companyId, onBehalfOfUserId: null };
    channelActor = { companyId: row.companyId, principalType: "agent", userId: null, agentId: row.authorAgentId, isInstanceAdmin: false } as HeadlessActorContext;
  } else if (row.authorUserId) {
    // The grant is read only from the schedule's own creation record, which createSchedule wrote as the author: exactly
    // one such entry, by a user whose id is the author's. A plugin can write activity entries (actorType "plugin"), so
    // an entry by anyone else, a second entry, or none grants nothing: the author is then decided by current access.
    const created = deploymentMode === "authenticated" ? [] : await tx
      .select({ actorType: activityLog.actorType, actorId: activityLog.actorId, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, row.companyId), eq(activityLog.entityType, "scheduled_board_post"),
        eq(activityLog.entityId, row.id), eq(activityLog.action, "schedule.created"))).limit(2);
    const localBoard = created.length === 1 && created[0]!.actorType === "user" && created[0]!.actorId === row.authorUserId
      && (created[0]!.details as { localTrusted?: unknown } | null | undefined)?.localTrusted === true;
    if (localBoard) {
      isAdmin = true;
      authActor = { type: "board", userId: row.authorUserId, source: "local_implicit", isInstanceAdmin: true };
      channelActor = { companyId: row.companyId, principalType: "local_trusted", userId: row.authorUserId, agentId: null, isInstanceAdmin: true } as HeadlessActorContext;
    } else {
      const [membership] = await tx.select({ id: companyMemberships.id }).from(companyMemberships)
        .where(and(eq(companyMemberships.companyId, row.companyId), eq(companyMemberships.principalType, "user"),
          eq(companyMemberships.principalId, row.authorUserId), eq(companyMemberships.status, "active"))).limit(1);
      const [admin] = await tx.select({ userId: instanceUserRoles.userId }).from(instanceUserRoles)
        .where(and(eq(instanceUserRoles.userId, row.authorUserId), eq(instanceUserRoles.role, "instance_admin"))).limit(1);
      isAdmin = Boolean(admin);
      if (!membership && !isAdmin) return SCHEDULE_AUTHOR_ACCESS_LOST;
      authActor = { type: "board", userId: row.authorUserId, companyIds: [row.companyId], source: "session" };
      channelActor = { companyId: row.companyId, principalType: "user", userId: row.authorUserId, agentId: null, isInstanceAdmin: isAdmin } as HeadlessActorContext;
    }
  } else {
    // Nobody: no grants and no membership, so a private issue, channel or project is closed to it. (Whether the target
    // is a person's protected chat is decided by scheduledPostConversationRefusal, which also treats this author as nobody.)
    if (issue && (issue.visibility === "private" || issue.privacyRootIssueId)) return SCHEDULE_AUTHOR_MISSING;
    const channelId = issue ? issue.channelId : target.channel?.id ?? null;
    if (channelId) {
      const ch = target.channel ?? (await tx.select().from(channels).where(eq(channels.id, channelId)).limit(1))[0];
      if (ch && ch.visibility === "private") return SCHEDULE_AUTHOR_MISSING;
      // A post into a channel creates an issue in its default project: a private project makes it private.
      if (!issue && ch?.defaultProjectId) {
        const [project] = await tx.select({ visibility: projects.visibility }).from(projects)
          .where(and(eq(projects.id, ch.defaultProjectId), eq(projects.companyId, row.companyId))).limit(1);
        if (project?.visibility === "private") return SCHEDULE_AUTHOR_MISSING;
      }
    }
    return null;
  }
  if (issue) {
    try {
      await assertCanonicalIssueAccessForActor(tx, authActor, issue, "issue:comment");
    } catch {
      return SCHEDULE_AUTHOR_ACCESS_LOST;
    }
  }
  const channelId = issue ? issue.channelId : target.channel?.id ?? null;
  if (channelId) {
    const ch = target.channel ?? (await tx.select().from(channels).where(eq(channels.id, channelId)).limit(1))[0];
    if (ch && !(await canAccessChannel(tx, ch, channelActor))) return SCHEDULE_AUTHOR_ACCESS_LOST;
  }
  return null;
}

/** Cancels the series at its first refusal: nothing posted or woken, a company-activity record carrying a reason code only. */
async function refuseOccurrence(
  tx: DbOrTx,
  row: typeof scheduledBoardPosts.$inferSelect,
  now: Date,
  reason: string,
): Promise<ScheduledPostRefusalWakeup | null> {
  const [existing] = await tx
    .select({ id: activityLog.id })
    .from(activityLog)
    .where(and(
      eq(activityLog.companyId, row.companyId),
      eq(activityLog.entityType, "scheduled_board_post"),
      eq(activityLog.entityId, row.id),
      eq(activityLog.action, "schedule.occurrence_refused"),
    ))
    .limit(1);
  let firstRefusal = false;
  if (!existing) {
    firstRefusal = true;
    await tx.insert(activityLog).values({
      companyId: row.companyId,
      actorType: "system",
      actorId: "scheduler",
      agentId: row.authorAgentId ?? null,
      action: "schedule.occurrence_refused",
      entityType: "scheduled_board_post",
      entityId: row.id,
      // Company activity: a reason code only. The target, whose it is and the explanation stay out of it, since every
      // member can read company activity and the target may be private. A person author's For you receipt rides on the
      // same row: handledForUserId names the author, and the generic sentence names no target, owner or explanation.
      details: {
        reason,
        ...(row.authorUserId
          ? {
              handledForUserId: row.authorUserId,
              receipt: {
                outcome: "schedule_refused",
                sourceKind: "scheduled_post",
                sourceId: row.id,
                issueId: null,
                title: null,
                actorUserId: "scheduler",
                text: scheduleRefusalReceiptText(reason),
              },
            }
          : {}),
      },
    });
  }
  await tx
    .update(scheduledBoardPosts)
    .set({ status: "cancelled", updatedAt: now })
    .where(eq(scheduledBoardPosts.id, row.id));
  if (!firstRefusal || !row.authorAgentId) return null;
  return {
    companyId: row.companyId,
    agentId: row.authorAgentId,
    scheduleId: row.id,
    reason,
    idempotencyKey: `schedule:${row.id}:refused`,
    paperclipAgentMessage: { text: scheduleRefusalAgentMessage(row.id, reason) },
  };
}

/**
 * Moves a due schedule past this occurrence: its next one when it repeats and is not past its end, else completed.
 * An occurrence that was skipped (not delivered) is not counted as a run.
 */
async function advanceSeries(tx: DbOrTx, row: typeof scheduledBoardPosts.$inferSelect, now: Date, delivered: boolean) {
  const runCount = (row.runCount ?? 0) + (delivered ? 1 : 0);
  const nextRun = row.intervalMs && row.intervalMs > 0 ? new Date(now.getTime() + row.intervalMs) : null;
  const more = nextRun !== null && (!row.untilAt || nextRun.getTime() <= row.untilAt.getTime());
  await tx
    .update(scheduledBoardPosts)
    .set(more ? { lastRunAt: now, runCount, nextRunAt: nextRun!, updatedAt: now } : { lastRunAt: now, runCount, status: "completed", updatedAt: now })
    .where(eq(scheduledBoardPosts.id, row.id));
}

export function createScheduledBoardPostsWorker(
  db: Db,
  opts: {
    onWakeAssignee?: (wake: ScheduledPostWakeup) => Promise<void>;
    onWakeAuthor?: (wake: ScheduledPostRefusalWakeup) => Promise<void>;
    /** The deployment this worker runs in: an authenticated one grants no local board, whatever a record says. */
    deploymentMode?: DeploymentMode;
  } = {},
) {
  const heartbeat = opts.onWakeAssignee || opts.onWakeAuthor ? null : heartbeatService(db);
  let cachedNextDueMs: number | null = null;

  async function refreshNextDueAt(): Promise<number | null> {
    const result = await db.execute<{ min_due: Date | string | null }>(sql`
      SELECT MIN(next_run_at) AS min_due
      FROM scheduled_board_posts
      WHERE status = 'scheduled'
    `);
    const raw = result[0]?.min_due ?? null;
    if (!raw) {
      cachedNextDueMs = null;
      return null;
    }
    const ms = raw instanceof Date ? raw.getTime() : Date.parse(String(raw));
    cachedNextDueMs = Number.isFinite(ms) ? ms : null;
    return cachedNextDueMs;
  }

  async function runDueScheduledPosts(signal?: AbortSignal): Promise<number> {
    let totalExecuted = 0;
    const batchLimit = 25;

    while (!signal?.aborted) {
      const committed = await db.transaction(async (tx) => {
        const dueResult = await tx.execute<{ id: string }>(sql`
          SELECT id
          FROM scheduled_board_posts
          WHERE status = 'scheduled'
            AND next_run_at <= now()
          ORDER BY next_run_at ASC
          LIMIT ${batchLimit}
          FOR UPDATE OF scheduled_board_posts SKIP LOCKED
        `);

        const dueIds = Array.from(dueResult).map((r) => r.id);
        if (dueIds.length === 0) {
          return {
            executedCount: 0,
            events: [] as BoardEventView[],
            wakeups: [] as ScheduledPostWakeup[],
            refusalWakeups: [] as ScheduledPostRefusalWakeup[],
          };
        }

        const dueRows = await tx
          .select()
          .from(scheduledBoardPosts)
          .where(inArray(scheduledBoardPosts.id, dueIds))
          .orderBy(asc(scheduledBoardPosts.nextRunAt));

        const now = new Date();
        const events: BoardEventView[] = [];
        const wakeups: ScheduledPostWakeup[] = [];
        const refusalWakeups: ScheduledPostRefusalWakeup[] = [];

        for (const row of dueRows) {
          const scheduleActor = row.authorAgentId
            ? {
                principalType: "agent" as const,
                userId: null,
                agentId: row.authorAgentId,
                agentName: row.authorProfile ?? null,
                actorProfile: row.authorProfile ?? null,
              }
            : row.authorUserId
              ? {
                  principalType: "user" as const,
                  userId: row.authorUserId,
                  agentId: null,
                  agentName: null,
                  actorProfile: row.authorProfile ?? null,
                }
              : {
                  principalType: "system" as const,
                  actorProfile: row.authorProfile ?? "scheduler",
                };

          if (row.issueId) {
            const [issue] = await tx
              .select()
              .from(issues)
              .where(
                and(
                  eq(issues.id, row.issueId),
                  eq(issues.companyId, row.companyId),
                ),
              );

            // Recheck the author and conversation at each occurrence: a refusal cancels the series (nothing is posted
            // or woken) and records it.
            // The author's current access is checked first, on every delivery, as creation checks it: a post is never
            // written for someone who can no longer read and comment on its target, whatever refused it before.
            const refusalReason = !issue ? null
              : await scheduledPostAuthorAccessRefusal(tx, row, { issue, channel: null }, opts.deploymentMode)
                ?? (await scheduledPostConversationRefusal(tx, row, issue) ? SCHEDULE_CONVERSATION_REFUSED : null);
            if (refusalReason) {
              const refusalWake = await refuseOccurrence(tx, row, now, refusalReason);
              if (refusalWake) refusalWakeups.push(refusalWake);
              continue;
            }

            if (issue) {
              let channelPath: string | null = null;
              if (issue.channelId) {
                const [ch] = await tx
                  .select({ path: channels.path })
                  .from(channels)
                  .where(eq(channels.id, issue.channelId));
                channelPath = ch?.path ?? null;
              }

              const [comment] = await tx
                .insert(issueComments)
                .values({
                  companyId: row.companyId,
                  issueId: issue.id,
                  body: row.message,
                  kvLabels: row.kvLabels ?? {},
                  schemaBlocks: row.schemaBlocks ?? [],
                  authorType: row.authorAgentId
                    ? "agent"
                    : row.authorUserId
                      ? "user"
                      : "system",
                  authorAgentId: row.authorAgentId ?? null,
                  authorUserId: row.authorAgentId ? null : (row.authorUserId ?? null),
                  actorProfile: row.authorProfile ?? null,
                })
                .returning();

              events.push(
                await appendBoardEvent(tx, {
                  companyId: row.companyId,
                  type: "comment.posted",
                  channelId: issue.channelId,
                  channelPath,
                  issueId: issue.id,
                  identifier: issue.identifier ?? issue.id,
                  actor: scheduleActor,
                  payload: {
                    commentId: comment!.id,
                    body: comment!.body,
                    kvLabels: comment!.kvLabels ?? {},
                    blocks: comment!.schemaBlocks ?? [],
                    scheduleId: row.id,
                  },
                }),
              );

              if (
                !row.postOnly &&
                issue.assigneeAgentId &&
                issue.status !== "done" &&
                issue.status !== "cancelled"
              ) {
                wakeups.push({
                  companyId: row.companyId,
                  issueId: issue.id,
                  assigneeAgentId: issue.assigneeAgentId,
                  scheduleId: row.id,
                  commentId: comment!.id,
                  authorType: row.authorAgentId
                    ? "agent"
                    : row.authorUserId
                      ? "user"
                      : "system",
                  authorAgentId: row.authorAgentId ?? null,
                  authorUserId: row.authorAgentId ? null : (row.authorUserId ?? null),
                });
              }
            }
          } else if (row.channelId) {
            const [ch] = await tx
              .select()
              .from(channels)
              .where(eq(channels.id, row.channelId));

            // The same recheck for a channel target, which creates a thread or task (or posts) as the author: an author
            // that is nobody, or whose access to the channel cannot be proven, cancels the series at this occurrence.
            const channelRefusal = ch ? await scheduledPostAuthorAccessRefusal(tx, row, { issue: null, channel: ch }, opts.deploymentMode) : null;
            if (channelRefusal) {
              const refusalWake = await refuseOccurrence(tx, row, now, channelRefusal);
              if (refusalWake) refusalWakeups.push(refusalWake);
              continue;
            }

            if (ch) {
              const [maxRow] = await tx
                .select({
                  maxNum: sql<number>`coalesce(max(${issues.issueNumber}), 0)`,
                })
                .from(issues)
                .where(eq(issues.companyId, row.companyId));
              const currentMax = Number(maxRow?.maxNum ?? 0);

              const [company] = await tx
                .update(companies)
                .set({
                  issueCounter: sql`greatest(${companies.issueCounter}, ${currentMax}) + 1`,
                })
                .where(eq(companies.id, row.companyId))
                .returning({
                  issueCounter: companies.issueCounter,
                  issuePrefix: companies.issuePrefix,
                });

              const issueNumber = company!.issueCounter;
              const identifier = `${company!.issuePrefix}-${issueNumber}`;
              const split = splitMessageIntoTitleAndDescription(row.message);
              const title = credentialSafeTaskTitle(split.title);
              const description = split.description;
              const status = row.postOnly ? "backlog" : "todo";
              let issueVisibility: "open" | "private" =
                ch.visibility === "private" ? "private" : "open";
              if (ch.defaultProjectId && issueVisibility !== "private") {
                const [projRow] = await tx
                  .select({ visibility: projects.visibility })
                  .from(projects)
                  .where(
                    and(
                      eq(projects.id, ch.defaultProjectId),
                      eq(projects.companyId, row.companyId),
                    ),
                  )
                  .limit(1);
                if (projRow?.visibility === "private") {
                  issueVisibility = "private";
                }
              }
              const newIssueId = randomUUID();

              const [createdIssue] = await tx
                .insert(issues)
                .values({
                  id: newIssueId,
                  companyId: row.companyId,
                  channelId: ch.id,
                  projectId: ch.defaultProjectId ?? null,
                  visibility: issueVisibility,
                  privacyRootIssueId:
                    issueVisibility === "private" ? newIssueId : null,
                  title,
                  description,
                  status,
                  scope: "channel",
                  priority: "medium",
                  issueNumber,
                  identifier,
                  kvLabels: row.kvLabels ?? {},
                  schemaBlocks: row.schemaBlocks ?? [],
                  createdByAgentId: row.authorAgentId ?? null,
                  createdByUserId: row.authorAgentId
                    ? null
                    : (row.authorUserId ?? null),
                  createdByProfile: row.authorProfile ?? null,
                  originKind: "scheduled_post",
                  originId: row.id,
                })
                .returning();

              await tx
                .update(channels)
                .set({ lastActivityAt: now, updatedAt: now })
                .where(eq(channels.id, ch.id));

              if (row.postOnly) {
                events.push(
                  await appendBoardEvent(tx, {
                    companyId: row.companyId,
                    type: "thread.posted",
                    channelId: ch.id,
                    channelPath: ch.path,
                    issueId: createdIssue!.id,
                    identifier,
                    actor: scheduleActor,
                    payload: {
                      title,
                      body: row.message,
                      kvLabels: row.kvLabels ?? {},
                      tagLabels: [],
                      blocks: row.schemaBlocks ?? [],
                      scheduleId: row.id,
                    },
                  }),
                );
              } else {
                events.push(
                  await appendBoardEvent(tx, {
                    companyId: row.companyId,
                    type: "task.created",
                    channelId: ch.id,
                    channelPath: ch.path,
                    issueId: createdIssue!.id,
                    identifier,
                    actor: scheduleActor,
                    payload: {
                      title,
                      body: row.message,
                      kvLabels: row.kvLabels ?? {},
                      tagLabels: [],
                      blocks: row.schemaBlocks ?? [],
                      scheduleId: row.id,
                    },
                  }),
                );
                events.push(
                  await appendBoardEvent(tx, {
                    companyId: row.companyId,
                    type: "task.ready",
                    channelId: ch.id,
                    channelPath: ch.path,
                    issueId: createdIssue!.id,
                    identifier,
                    actor: scheduleActor,
                    payload: {
                      kvLabels: row.kvLabels ?? {},
                      tagLabels: [],
                      scheduleId: row.id,
                    },
                  }),
                );
              }
            }
          }

          await advanceSeries(tx, row, now, true);
        }

        return { executedCount: dueRows.length, events, wakeups, refusalWakeups };
      });

      for (const ev of committed.events) {
        publishCommittedBoardEvent(ev);
      }

      for (const wake of committed.wakeups) {
        try {
          if (opts.onWakeAssignee) {
            await opts.onWakeAssignee(wake);
          } else if (heartbeat) {
            await heartbeat.wakeup(wake.assigneeAgentId, {
              source: "automation",
              triggerDetail: "system",
              reason: "scheduled_monitor",
              payload: {
                issueId: wake.issueId,
                scheduleId: wake.scheduleId,
                commentId: wake.commentId,
                mutation: "schedule",
              },
              idempotencyKey: `schedule:${wake.scheduleId}:${wake.commentId}`,
              requestedByActorType: wake.authorType,
              requestedByActorId:
                wake.authorType === "agent"
                  ? wake.authorAgentId ?? "unknown-agent"
                  : wake.authorType === "user"
                    ? wake.authorUserId ?? "board"
                    : "scheduler",
              contextSnapshot: {
                issueId: wake.issueId,
                taskId: wake.issueId,
                scheduleId: wake.scheduleId,
                wakeReason: "scheduled_monitor",
              },
            });
          }
        } catch (err) {
          logger.warn(
            { err, scheduleId: wake.scheduleId, issueId: wake.issueId },
            "Failed to wake assignee for scheduled issue monitor",
          );
        }
      }

      for (const wake of committed.refusalWakeups) {
        try {
          if (opts.onWakeAuthor) {
            await opts.onWakeAuthor(wake);
          } else if (heartbeat) {
            await heartbeat.wakeup(wake.agentId, {
              source: "automation",
              triggerDetail: "system",
              reason: "scheduled_post_refused",
              payload: {
                scheduleId: wake.scheduleId,
                reason: wake.reason,
              },
              idempotencyKey: wake.idempotencyKey,
              requestedByActorType: "system",
              requestedByActorId: "scheduler",
              contextSnapshot: {
                scheduleId: wake.scheduleId,
                wakeReason: "scheduled_post_refused",
                paperclipAgentMessage: {
                  text: wake.paperclipAgentMessage.text,
                  source: "scheduled_post_refused",
                },
              },
            });
          }
        } catch (err) {
          logger.warn(
            { err, scheduleId: wake.scheduleId, agentId: wake.agentId },
            "Failed to tell a scheduled post's agent author that its series was refused",
          );
        }
      }

      totalExecuted += committed.executedCount;
      if (committed.executedCount < batchLimit) break;
    }

    await refreshNextDueAt();
    return totalExecuted;
  }

  return {
    runDueScheduledPosts,
    refreshNextDueAt,
    nextRunAt: () => cachedNextDueMs,
    deliveryTask: {
      retryMs: 5_000,
      coalesceMs: 50,
      pausePassiveMaintenance: true,
      run: async (signal: AbortSignal) => {
        await runDueScheduledPosts(signal);
      },
      hasPending: async (runAllowed = true) => {
        if (!runAllowed) return false;
        return cachedNextDueMs !== null && cachedNextDueMs <= Date.now();
      },
      nextRunAt: () => cachedNextDueMs,
      nextRunAtOnError: () => cachedNextDueMs,
    },
  };
}
