import { createHash } from "node:crypto";
import {
  and,
  asc,
  desc,
  eq,
  gt,
  inArray,
  isNotNull,
  isNull,
  like,
  lt,
  notInArray,
  or,
  sql,
} from "drizzle-orm";
import { Router, type Request, type Response, type NextFunction } from "express";
import type { Db } from "@paperclipai/db";
import { assertMayControlPrimaryAgent, primaryAgentRuleAlwaysAllows } from "./primary-agent-gates.js";
import {
  boardEvents,
  channels,
  issueComments,
  issueRelations,
  issues,
  issueThreadInteractions,
  primeDatabaseWorkTransactionId,
  projects,
} from "@paperclipai/db";
import {
  createChannelInputSchema,
  ISSUE_PRIORITIES,
  ISSUE_SCOPES,
  ISSUE_STATUSES,
  isUuidLike,
  matchesLabelFilter,
  parseEventCursor,
  parseLabelFilterExpr,
  parseSchemaRef,
  SCHEMA_REF_REGEX,
  type BoardEventView,
  type DeploymentMode,
  type InteractionView,
  type IssuePriority,
  type IssueScope,
  type IssueStatus,
  type SchemaBlock,
  type ThreadDetailView,
} from "@paperclipai/shared";
import { badRequest, conflict, forbidden, unprocessable } from "../errors.js";
import { assertMoveAllowed, assertNewPrivateRootAllowed, newPrivateRootsDisabled } from "../services/new-private-root.js";
import { authorizationService } from "../services/authorization.js";
import { agentMessage } from "../services/agent-messages.js";
import { markMessageBoundary, moveWaitingMessages } from "../services/agent-message-finish.js";
import { messageAnswer, startAgentMessage } from "../services/agent-message-delivery.js";
import { assertNoRefusedTextForAgent } from "../services/native-runtime/refused-conversation.fork.js";
import { withIssueReopenResumeEvidence } from "../services/issue-reopen-resume-evidence.js";
import { heartbeatService } from "../services/heartbeat.js";
import { withholdHeldAnswers } from "../services/held-answer-reads.js";
import {
  addChannelMember,
  dispatchManagedChannelPoolBestEffort,
  dispatchManagedChannelPoolsForCompletedIssueBestEffort,
  listChannelMembers,
  removeChannelMember,
  updateChannel,
} from "../services/headless-channel-admin.js";
import {
  createActivityDetailsRedactor,
  logActivity,
  publishActivity,
  type ActivityPublication,
} from "../services/activity-log.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../services/delivery-work-notifications.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { executeIssuePostCommitActions, issueService, listIssueDependencyReadinessMap, type IssuePostCommitAction } from "../services/issues.js";
import { recordTaskContentWithdrawn, replacedTitleIsWithdrawn } from "../services/managed-ai-session-personal-use.js";
import { extractClaimToken, verifyClaimToken } from "../services/headless-task-queue.js";
import {
  buildChannelViews,
  createChannelPost,
  ensureChannel,
  listChannels,
  listChannelThreads,
  normalizeChannelPathOrThrow,
  resolveAssigneeAgent,
  validateWritableKvLabelsOrThrow,
} from "../services/headless-channels.js";
import {
  allowsUnchanneledScope,
  appendBoardEvent,
  assertCanonicalIssueAccess,
  assertChannelAccess,
  assertIssueChannelScopeAccess,
  buildSqlIssueLabelFilterCondition,
  canAccessChannel,
  channelSubtreeCondition,
  enforceHeadlessScopes,
  findInaccessibleChannelIds,
  getLatestCompanyEventCursor,
  loadHeadlessIssueView,
  loadHeadlessIssueViews,
  mintTimeOrderedUuid,
  publishCommittedBoardEvent,
  resolveHeadlessActor,
  resolveHeadlessIssueReadCondition,
  resolveIssueByIdOrIdentifier,
  resolveIssueCommentTarget,
  resolveProjectReference,
  serializeCommentView,
  touchChannelsLastActivity,
  tryResolveFastBoardReadActor,
} from "../services/headless-common.js";
import { executeCoalescedHeadlessComment } from "../services/headless-comment-group-commit.js";
import { emitChatStartedIfFirstOwnerTurn } from "../services/product-telemetry.js";
import {
  createBatchIssuesPlan,
  mutateIssueKvLabels,
} from "../services/headless-labels-batch.js";
import {
  assertSchemaExists,
  createCompanySchema,
  formatBlocksAsFencedJson,
  getCompanySchema,
  listCompanySchemas,
  validateSchemaBlocks,
} from "../services/headless-schemas.js";

function toStringArray(val: unknown): string[] {
  if (val === undefined || val === null) return [];
  const rawList = Array.isArray(val) ? val : [val];
  return rawList
    .filter((x): x is string => typeof x === "string")
    .flatMap((x) => x.split(","))
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

function mapInteractionRowToView(
  row: typeof issueThreadInteractions.$inferSelect,
  identifier: string,
  cursor: string,
): InteractionView {
  const payload = (row.payload ?? {}) as unknown as Record<string, unknown>;
  const result = (row.result ?? {}) as unknown as Record<string, unknown>;
  const kind: InteractionView["kind"] =
    row.kind === "ask_user_questions"
      ? "ask_user_questions"
      : "request_confirmation";
  const status: InteractionView["status"] =
    row.status === "accepted" ||
    row.status === "rejected" ||
    row.status === "answered" ||
    row.status === "cancelled"
      ? row.status
      : "pending";
  const resolverPolicy: InteractionView["resolverPolicy"] =
    row.effectiveResolverPolicy === "human_only" ||
    row.effectiveResolverPolicy === "not_creator"
      ? row.effectiveResolverPolicy
      : "anyone";

  const prompt =
    row.title ??
    row.summary ??
    (typeof payload.prompt === "string" ? payload.prompt : "");

  let choices: string[] | undefined;
  if (Array.isArray(payload.questions) && payload.questions.length > 0) {
    const firstQ = payload.questions[0] as Record<string, unknown> | undefined;
    if (firstQ && Array.isArray(firstQ.options)) {
      choices = firstQ.options
        .map((opt) =>
          typeof opt === "string"
            ? opt
            : typeof (opt as { label?: unknown })?.label === "string"
              ? (opt as { label: string }).label
              : null,
        )
        .filter((x): x is string => Boolean(x));
    }
  }

  return {
    id: row.id,
    issueId: row.issueId,
    identifier,
    kind,
    status,
    prompt,
    ...(choices && choices.length > 0 ? { choices } : {}),
    resolverPolicy,
    continuationPolicy: row.continuationPolicy,
    answer:
      typeof result.summaryMarkdown === "string"
        ? result.summaryMarkdown
        : typeof result.answer === "string"
          ? result.answer
          : null,
    note:
      typeof result.reason === "string"
        ? result.reason
        : typeof result.note === "string"
          ? result.note
          : null,
    cursor,
    createdAt: row.createdAt.toISOString(),
    resolvedAt: row.resolvedAt ? row.resolvedAt.toISOString() : null,
  };
}

function isRestrictedBoardKeyRequest(req: Request): boolean {
  return (
    req.actor.source === "board_key" &&
    Boolean(
      req.actor.keyScopes?.channels ||
        (req.actor.keyScopes?.actions &&
          !req.actor.keyScopes.actions.some((a) => a.trim() === "*")),
    )
  );
}

/**
 * The canonical comment route takes a UUID as the request id. A client that
 * sends a readable id keeps its retry safety: the id is carried over as a UUID
 * derived from it, so the same id always names the same saved comment.
 */
function canonicalClientRequestId(readableId: string): string {
  const bytes = createHash("sha256")
    .update(`issue-comment-client-request-id:${readableId}`)
    .digest()
    .subarray(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export function headlessChannelsSchemasRoutes(
  db: Db,
  opts?: {
    deploymentMode?: DeploymentMode;
    heartbeat?: ReturnType<typeof heartbeatService>;
  },
): Router {
  const router = Router();
  const deploymentMode = opts?.deploymentMode;
  const heartbeat = opts?.heartbeat ?? heartbeatService(db);

  router.get(
    "/companies/:companyId/channels",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const prefix =
        typeof req.query.prefix === "string" ? req.query.prefix : undefined;
      const fastActor = tryResolveFastBoardReadActor(req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });
      if (fastActor) {
        const items = await listChannels(db, companyId, fastActor, prefix, {
          verifyCompanyExists: true,
        });
        res.json({ items });
        return;
      }
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });
      const items = await listChannels(db, companyId, actor, prefix);
      res.json({ items });
    },
  );

  router.post(
    "/companies/:companyId/channels",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const parsed = createChannelInputSchema.safeParse(req.body ?? {});
      if (!parsed.success) {
        throw badRequest(
          parsed.error.issues
            .map((i) => `${i.path.join(".") || "$"}: ${i.message}`)
            .join("; "),
          {
            error: "validation_error",
            code: "validation_error",
            issues: parsed.error.issues,
          },
        );
      }

      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "post",
        requiredChannel: parsed.data.path,
      });

      const publications: ActivityPublication[] = [];
      const view = await db.transaction(async (tx) => {
        const ch = await ensureChannel(tx, companyId, actor, parsed.data, {
          allowUpdateExisting: true,
          publications,
        });
        const views = await buildChannelViews(tx, companyId, [ch]);
        return views[0]!;
      });
      for (const pub of publications) {
        publishActivity(pub);
      }

      res.status(201).json(view);
    },
  );

  router.patch(
    "/companies/:companyId/channels",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const body = (req.body ?? {}) as Record<string, unknown>;
      const channelRef =
        typeof body.channel === "string" && body.channel.trim()
          ? body.channel.trim()
          : typeof req.query.channel === "string" && req.query.channel.trim()
            ? req.query.channel.trim()
            : "";
      if (!channelRef) {
        throw badRequest("Channel path or ID is required");
      }
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "channels.manage",
        requiredChannel: channelRef,
      });
      const updated = await updateChannel(db, companyId, channelRef, actor, body, {
        heartbeat,
      });
      res.json(updated);
    },
  );

  router.get(
    "/companies/:companyId/channels/members",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const channelRef =
        typeof req.query.channel === "string" ? req.query.channel.trim() : "";
      if (!channelRef) {
        throw badRequest("Query parameter 'channel' is required");
      }
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
        requiredChannel: channelRef,
      });
      const items = await listChannelMembers(db, companyId, channelRef, actor);
      res.json({ items });
    },
  );

  router.post(
    "/companies/:companyId/channels/members",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const body = (req.body ?? {}) as Record<string, unknown>;
      const channelRef =
        typeof body.channel === "string" ? body.channel.trim() : "";
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "channels.manage",
        ...(channelRef ? { requiredChannel: channelRef } : {}),
      });
      const member = await addChannelMember(db, companyId, actor, body);
      res.status(201).json(member);
    },
  );

  router.delete(
    "/companies/:companyId/channels/members",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const body = (req.body && typeof req.body === "object"
        ? { ...(req.body as Record<string, unknown>) }
        : {}) as Record<string, unknown>;
      if (!body.channel && typeof req.query.channel === "string") {
        body.channel = req.query.channel;
      }
      if (!body.agent && typeof req.query.agent === "string") {
        body.agent = req.query.agent;
      }
      if (!body.userId && typeof req.query.userId === "string") {
        body.userId = req.query.userId;
      }
      const channelRef =
        typeof body.channel === "string" ? body.channel.trim() : "";
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "channels.manage",
        ...(channelRef ? { requiredChannel: channelRef } : {}),
      });
      const result = await removeChannelMember(db, companyId, actor, body);
      res.json(result);
    },
  );

  router.post(
    "/companies/:companyId/channels/posts",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const body = (req.body ?? {}) as Record<string, unknown>;
      const requiredAction =
        body.status === "todo" ? "tasks.create" : "post";
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction,
      });

      const result = await createChannelPost(db, companyId, actor, body,
        // Work for another person's primary agent is theirs to assign (the rule lets some actors through outright).
        primaryAgentRuleAlwaysAllows(req.actor) ? {} : {
          assertMayAssignAgent: (agentId: string) => assertMayControlPrimaryAgent(db, req, { companyId, agentId }, "tasks:assign"),
        });
      if (
        result.created &&
        result.issue.status === "todo" &&
        !result.issue.assigneeAgentId &&
        !result.issue.assigneeUserId &&
        result.issue.channelId
      ) {
        await dispatchManagedChannelPoolBestEffort(db, companyId, result.issue.channelId, {
          heartbeat,
          actor,
        });
      }
      res.status(result.created ? 201 : 200).json(result.issue);
    },
  );

  router.get(
    "/companies/:companyId/channels/threads",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });

      const channel =
        typeof req.query.channel === "string" && req.query.channel.trim()
          ? req.query.channel
          : "general";
      const status = toStringArray(req.query.status);
      const label = toStringArray(req.query.label);
      const after =
        typeof req.query.after === "string" ? req.query.after : undefined;
      const rawLimit =
        typeof req.query.limit === "string"
          ? Number.parseInt(req.query.limit, 10)
          : undefined;
      const limit =
        rawLimit !== undefined && Number.isFinite(rawLimit)
          ? rawLimit
          : undefined;

      const page = await listChannelThreads(db, companyId, actor, {
        channel,
        status: status.length > 0 ? status : undefined,
        label: label.length > 0 ? label : undefined,
        after,
        limit,
        readCondition: await resolveHeadlessIssueReadCondition(db, req),
      });
      res.json(page);
    },
  );

  router.patch("/issues/:id/kv-labels", async (req: Request, res: Response) => {
    const issue = await resolveIssueByIdOrIdentifier(db, req.params.id as string);
    const actor = await resolveHeadlessActor(db, req, issue.companyId, {
      deploymentMode,
      requiredAction: "label",
    });
    await assertCanonicalIssueAccess(db, req, issue, "issue:mutate");
    await assertIssueChannelScopeAccess(db, issue, actor);
    const updated = await mutateIssueKvLabels(
      db,
      issue.id,
      actor,
      req.body ?? {},
    );
    res.json(updated);
  });

  router.get(
    "/companies/:companyId/schemas",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });
      const items = await listCompanySchemas(db, companyId, actor);
      res.json({ items });
    },
  );

  router.get(
    "/companies/:companyId/schemas/:ref",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });
      const schema = await getCompanySchema(
        db,
        companyId,
        req.params.ref as string,
        actor,
      );
      res.json(schema);
    },
  );

  router.post(
    "/companies/:companyId/schemas",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "post",
      });
      const result = await createCompanySchema(
        db,
        companyId,
        actor,
        req.body ?? {},
      );
      res.status(result.created ? 201 : 200).json(result);
    },
  );

  router.post(
    "/companies/:companyId/issues/batch",
    async (req: Request, res: Response) => {
      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "tasks.create",
      });
      const result = await createBatchIssuesPlan(
        db,
        companyId,
        actor,
        req.body ?? {},
        // Work for another person's primary agent is theirs to assign (the rule lets some actors through outright).
        primaryAgentRuleAlwaysAllows(req.actor) ? {} : {
          assertMayAssignAgent: (agentId: string) => assertMayControlPrimaryAgent(db, req, { companyId, agentId }, "tasks:assign"),
        },
      );
      if (!result.idempotentReplay) {
        const channelIds = Array.from(
          new Set(
            result.tasks
              .map((t) => t.issue.channelId)
              .filter((id): id is string => Boolean(id)),
          ),
        );
        for (const chId of channelIds) {
          await dispatchManagedChannelPoolBestEffort(db, companyId, chId, {
            heartbeat,
            actor,
          });
        }
      }
      res.status(result.idempotentReplay ? 200 : 201).json(result);
    },
  );

  // Headless interceptor: POST /issues/:id/comments
  router.post(
    "/issues/:id/comments",
    async (req: Request, res: Response, next: NextFunction) => {
      const b =
        req.body && typeof req.body === "object"
          ? (req.body as Record<string, unknown>)
          : {};
      const hasHeadlessBody =
        b.labels !== undefined ||
        b.blocks !== undefined ||
        b.schema !== undefined ||
        b.after !== undefined ||
        b.afterCommentId !== undefined ||
        b.internal !== undefined ||
        b.idempotencyKey !== undefined ||
        (b.text !== undefined && b.body === undefined);
      const hasCanonicalOnlyBody =
        b.kvLabels !== undefined ||
        b.schemaBlocks !== undefined ||
        b.attachmentIds !== undefined ||
        (typeof b.clientRequestId === "string" &&
          isUuidLike(b.clientRequestId.trim())) ||
        b.reopen !== undefined ||
        b.resume !== undefined ||
        b.request !== undefined ||
        b.note !== undefined ||
        b.interrupt !== undefined ||
        b.presentation !== undefined ||
        b.metadata !== undefined ||
        b.nativeCommand !== undefined;
      const hasProfileHeader = Boolean(req.header("x-paperclip-actor-profile"));
      const isExplicitHeadless = hasHeadlessBody || hasProfileHeader;

      // The route is chosen by what the request asks for, never by the shape of
      // its request id. A comment that goes to the canonical route is judged
      // there, including whom it wakes, so a readable id is handed over as a UUID.
      const handToCanonicalRoute = () => {
        if (
          typeof b.clientRequestId === "string" &&
          b.clientRequestId.trim().length > 0 &&
          !isUuidLike(b.clientRequestId.trim())
        ) {
          b.clientRequestId = canonicalClientRequestId(b.clientRequestId.trim());
        }
        next();
      };

      let targetIssue: Awaited<ReturnType<typeof resolveIssueCommentTarget>>;
      try {
        targetIssue = await resolveIssueCommentTarget(
          db,
          req.params.id as string,
        );
      } catch {
        handToCanonicalRoute();
        return;
      }

      const isHeadless =
        req.actor?.source !== "mcp_oauth" &&
        (isExplicitHeadless ||
          (!hasCanonicalOnlyBody && targetIssue.channelId !== null));
      const isRestrictedKey = isRestrictedBoardKeyRequest(req);
      if (!isHeadless && !isRestrictedKey) {
        handToCanonicalRoute();
        return;
      }

      const actor = await resolveHeadlessActor(db, req, targetIssue.companyId, {
        deploymentMode,
        requiredAction: "post",
      });
      await assertCanonicalIssueAccess(db, req, targetIssue, "issue:comment");

      const { channelPath } = await assertIssueChannelScopeAccess(
        db,
        targetIssue,
        actor,
      );
      if (!isHeadless) {
        handToCanonicalRoute();
        return;
      }

      const mergedKvLabels = validateWritableKvLabelsOrThrow({
        ...((b.labels && typeof b.labels === "object" ? b.labels : {}) as Record<
          string,
          unknown
        >),
        ...((b.kvLabels && typeof b.kvLabels === "object"
          ? b.kvLabels
          : {}) as Record<string, unknown>),
      });

      const combinedBlocks: SchemaBlock[] = Array.isArray(b.blocks)
        ? (b.blocks as SchemaBlock[])
        : [];
      if (b.schema && typeof b.schema === "object") {
        const schemaInput = b.schema as { ref?: unknown; data?: unknown };
        if (
          typeof schemaInput.ref !== "string" ||
          !SCHEMA_REF_REGEX.test(schemaInput.ref.trim()) ||
          !schemaInput.data ||
          typeof schemaInput.data !== "object" ||
          Array.isArray(schemaInput.data)
        ) {
          throw badRequest("Invalid 'schema' block input", {
            error: "validation_error",
            code: "validation_error",
          });
        }
        const parsedRef = parseSchemaRef(schemaInput.ref);
        combinedBlocks.push({
          schema: parsedRef.name,
          version: parsedRef.version,
          data: schemaInput.data as Record<string, unknown>,
        });
      }
      const validatedBlocks =
        combinedBlocks.length > 0
          ? await validateSchemaBlocks(
              db,
              targetIssue.companyId,
              combinedBlocks,
            )
          : [];

      let bodyText =
        typeof b.body === "string" && b.body.length > 0
          ? b.body
          : typeof b.text === "string" && b.text.length > 0
            ? b.text
            : "";
      if (!bodyText.trim()) {
        if (validatedBlocks.length > 0) {
          bodyText = formatBlocksAsFencedJson(validatedBlocks);
        } else {
          throw badRequest("Comment body or blocks required", {
            error: "validation_error",
            code: "validation_error",
          });
        }
      }

      const afterCursor =
        typeof b.afterCommentId === "string"
          ? b.afterCommentId.trim()
          : typeof b.after === "string"
            ? b.after.trim()
            : undefined;
      const clientRequestId =
        typeof b.idempotencyKey === "string" && b.idempotencyKey.trim()
          ? b.idempotencyKey.trim()
          : typeof b.clientRequestId === "string" && b.clientRequestId.trim()
            ? b.clientRequestId.trim()
            : null;
      const authorUserId = actor.agentId ? null : (actor.userId ?? "local-board");
      const identifier = targetIssue.identifier ?? targetIssue.id;

      // A peer message is run-authored even when sent through the headless API.
      // Keep it on the ordinary comment service's transaction and privacy fences.
      const peerAgentId = targetIssue.conversationAgentId && actor.agentId !== targetIssue.conversationAgentId
        ? actor.agentId : null;
      const agentInput = peerAgentId ?? (!targetIssue.conversationAgentId ? actor.agentId : null);
      if (agentInput && b.onBehalfOfUserId != null) throw forbidden("Comment attribution is server-owned");
      const request = b.resume === true || b.request === true;
      if (request && b.note === true) throw badRequest("Choose a note or a request, not both");
      let commentOnly = false;
      if (agentInput && !peerAgentId && (request || !["done", "cancelled"].includes(targetIssue.status))) {
        try { await assertCanonicalIssueAccess(db, req, targetIssue, "issue:mutate"); }
        catch (err) {
          if ((err as { status?: number })?.status !== 403) throw err;
          commentOnly = true; // issue:comment already passed; never upgrade it to change authority
        }
      }
      if (!agentInput && !clientRequestId && afterCursor === undefined) {
        const coalesced = await executeCoalescedHeadlessComment(
          db,
          targetIssue.companyId,
          {
            actor,
            targetIssue,
            channelPath,
            authorUserId,
            bodyText,
            mergedKvLabels,
            validatedBlocks,
            internal: Boolean(b.internal),
          },
        );
        res.status(coalesced.created ? 201 : 200).json(coalesced.comment);
        return;
      }

      const activityRedactor = await createActivityDetailsRedactor(db);
      const publications: ActivityPublication[] = [];
      const reopenActions: IssuePostCommitAction[] = [];
      let committedEvent: BoardEventView | null = null;

      const txResult = await db.transaction(async (tx) => {
        if (peerAgentId) {
          // Match addComment's lock order, including when a cursor or request key needs the issue row first.
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${targetIssue.companyId}`}, 0))`);
        }
        await tx
          .select({ id: issues.id })
          .from(issues)
          .where(and(eq(issues.id, targetIssue.id), eq(issues.companyId, targetIssue.companyId)))
          .for("update");

        if (clientRequestId) {
          const [existing] = await tx
            .select()
            .from(issueComments)
            .where(
              and(
                eq(issueComments.issueId, targetIssue.id),
                eq(issueComments.clientRequestId, clientRequestId),
                actor.agentId
                  ? eq(issueComments.authorAgentId, actor.agentId)
                  : eq(issueComments.authorUserId, authorUserId!),
              ),
            )
            .limit(1);
          if (existing) {
            const cursor = await getLatestCompanyEventCursor(
              tx,
              targetIssue.companyId,
            );
            return {
              comment: serializeCommentView(existing, identifier, cursor),
              created: false,
            };
          }
        }

        if (afterCursor !== undefined) {
          const [latest] = await tx
            .select({ id: issueComments.id })
            .from(issueComments)
            .where(
              and(
                eq(issueComments.issueId, targetIssue.id),
                isNull(issueComments.deletedAt),
              ),
            )
            .orderBy(desc(issueComments.createdAt), desc(issueComments.id))
            .limit(1);

          const matches = latest
            ? afterCursor === latest.id
            : afterCursor === "none";
          if (!matches) {
            throw conflict(
              `New comments were posted after '${afterCursor}' (latest: ${latest?.id ?? "none"}). Read the thread before replying.`,
              {
                error: "stale_reply_cursor",
                code: "stale_reply_cursor",
                latestCommentId: latest?.id ?? null,
                next: [`pc read ${identifier}`],
              },
            );
          }
        }

        const now = new Date();
        const inserted = agentInput ? {
          ...await issueService(db).addComment(targetIssue.id, bodyText, {
            agentId: agentInput, runId: req.actor.runId, onBehalfOfUserId: req.actor.onBehalfOfUserId ?? null,
          }, {
            headlessPeerComment: { id: mintTimeOrderedUuid(now.getTime()), actorProfile: actor.actorProfile,
              noSync: Boolean(b.internal), task: !peerAgentId },
            message: { note: b.note === true, request, commentOnly,
              reopen: request && targetIssue.status === "done" ? async (conn, status) => {
                if (status !== "done") throw conflict("Task changed before the request");
                const updated = await withIssueReopenResumeEvidence({ issueId: targetIssue.id, reopenedFrom: status,
                  actorType: "agent", actorId: agentInput, agentId: agentInput, runId: req.actor.runId }, () =>
                  issueService(db).update(targetIssue.id, { status: "todo", actorAgentId: agentInput,
                    actorRunId: req.actor.runId, beforeLockedUpdate: async (tx, locked) => {
                      if (locked.assigneeAgentId !== targetIssue.assigneeAgentId) throw conflict("Task changed before the request");
                      await assertNoRefusedTextForAgent(tx, locked, { ...locked, status: "todo" });
                    } }, conn, publications, reopenActions));
                if (!updated) throw conflict("Task changed before the request");
              } : undefined },
            clientRequestId: clientRequestId ?? undefined, kvLabels: mergedKvLabels, schemaBlocks: validatedBlocks,
            createdAt: now,
          }, tx),
          noSync: Boolean(b.internal),
        } : await tx
          .insert(issueComments)
          .values({
            id: mintTimeOrderedUuid(now.getTime()),
            companyId: targetIssue.companyId,
            issueId: targetIssue.id,
            authorAgentId: actor.agentId,
            authorUserId,
            authorType: actor.agentId ? "agent" : "user",
            actorProfile: actor.actorProfile,
            body: bodyText,
            kvLabels: mergedKvLabels,
            schemaBlocks: validatedBlocks,
            noSync: Boolean(b.internal),
            clientRequestId,
            createdAt: now,
            updatedAt: now,
          })
          .returning({
            id: issueComments.id,
            issueId: issueComments.issueId,
            body: issueComments.body,
            authorType: issueComments.authorType,
            authorUserId: issueComments.authorUserId,
            authorAgentId: issueComments.authorAgentId,
            actorProfile: issueComments.actorProfile,
            kvLabels: issueComments.kvLabels,
            schemaBlocks: issueComments.schemaBlocks,
            noSync: issueComments.noSync,
            createdAt: issueComments.createdAt,
            xid: sql<string>`pg_current_xact_id()::text`,
          }).then(([row]) => row);

        if (inserted && "xid" in inserted) {
          primeDatabaseWorkTransactionId(tx, inserted.xid);
          // addComment already touches the issue for peer messages.
          await tx.update(issues).set({ updatedAt: now }).where(eq(issues.id, targetIssue.id));
        }

        if (inserted && !actor.agentId) {
          await emitChatStartedIfFirstOwnerTurn(tx as unknown as Db, {
            issueId: targetIssue.id,
            actor: { userId: authorUserId },
            commentIds: [inserted.id],
          });
        }

        await touchChannelsLastActivity(tx, [targetIssue.channelId], now);

        await logActivity(
          tx as unknown as Db,
          {
            companyId: targetIssue.companyId,
            actorType: actor.principalType === "agent" ? "agent" : "user",
            actorId:
              actor.principalType === "agent"
                ? actor.agentId!
                : (actor.userId ?? "local-board"),
            agentId: actor.agentId,
            issueId: targetIssue.id,
            runId: agentInput ? req.actor.runId : null,
            responsibleUserIdOverride: actor.responsibleUserId,
            action: "issue.comment_added",
            entityType: "issue",
            entityId: targetIssue.id,
            details: {
              commentId: inserted!.id,
              identifier,
              internal: Boolean(b.internal),
              source: "headless",
              ...(actor.actorProfile ? { actorProfile: actor.actorProfile } : {}),
            },
          },
          publications,
          { redactor: activityRedactor },
        );

        committedEvent = await appendBoardEvent(tx, {
          companyId: targetIssue.companyId,
          type: "comment.posted",
          channelId: targetIssue.channelId,
          channelPath,
          issueId: targetIssue.id,
          identifier,
          actor,
          payload: {
            commentId: inserted!.id,
            body: inserted!.body.slice(0, 4000),
            blocks: validatedBlocks,
            labels: mergedKvLabels,
            internal: Boolean(b.internal),
          },
        });

        return {
          comment: serializeCommentView(
            inserted!,
            identifier,
            committedEvent.cursor,
          ),
          created: true,
        };
      });

      if (txResult.created) {
        for (const pub of publications) {
          publishActivity(pub);
        }
        if (committedEvent) {
          publishCommittedBoardEvent(committedEvent);
        }
      }

      if (reopenActions.length) await executeIssuePostCommitActions(db, reopenActions);
      const message = agentInput ? await agentMessage(db, txResult.comment.id) : undefined;
      const attempt = txResult.created && message ? startAgentMessage(db, heartbeat.wakeup, message) : undefined;
      res.status(txResult.created ? 201 : 200).json(await messageAnswer(db, txResult.comment, message, attempt));
    },
  );

  // Headless interceptor: PATCH /issues/:id
  router.patch(
    "/issues/:id",
    async (req: Request, res: Response, next: NextFunction) => {
      const b =
        req.body && typeof req.body === "object"
          ? (req.body as Record<string, unknown>)
          : {};
      const isHeadless =
        req.actor?.source !== "mcp_oauth" &&
        (b.labels !== undefined ||
          b.for !== undefined ||
          b.resultSchema !== undefined ||
          Boolean(req.header("x-paperclip-actor-profile")));
      const isRestrictedKey = isRestrictedBoardKeyRequest(req);

      if (!isHeadless && !isRestrictedKey) {
        next();
        return;
      }

      let targetIssue: Awaited<ReturnType<typeof resolveIssueCommentTarget>>;
      try {
        targetIssue = await resolveIssueCommentTarget(
          db,
          req.params.id as string,
        );
      } catch {
        next();
        return;
      }
      const actor = await resolveHeadlessActor(db, req, targetIssue.companyId, {
        deploymentMode,
        requiredAction: isHeadless ? "tasks.create" : "write",
      });
      await assertCanonicalIssueAccess(db, req, targetIssue, "issue:mutate");

      const { channelPath } = await assertIssueChannelScopeAccess(
        db,
        targetIssue,
        actor,
      );
      if (!isHeadless) {
        next();
        return;
      }

      if (b.visibility === "private") assertNewPrivateRootAllowed("task");
      let labelPatch: Record<string, string> | undefined;
      if (b.labels !== undefined || b.kvLabels !== undefined) {
        labelPatch = validateWritableKvLabelsOrThrow({
          ...((b.labels && typeof b.labels === "object"
            ? b.labels
            : {}) as Record<string, unknown>),
          ...((b.kvLabels && typeof b.kvLabels === "object"
            ? b.kvLabels
            : {}) as Record<string, unknown>),
        });
      }

      let nextStatus: IssueStatus | undefined;
      if (b.status !== undefined) {
        if (
          typeof b.status !== "string" ||
          !(ISSUE_STATUSES as readonly string[]).includes(b.status)
        ) {
          throw badRequest(`Invalid issue status '${String(b.status)}'`, {
            error: "validation_error",
            code: "validation_error",
          });
        }
        nextStatus = b.status as IssueStatus;
      }

      let nextPriority: IssuePriority | undefined;
      if (b.priority !== undefined) {
        if (
          typeof b.priority !== "string" ||
          !(ISSUE_PRIORITIES as readonly string[]).includes(b.priority)
        ) {
          throw badRequest(`Invalid priority '${String(b.priority)}'`, {
            error: "validation_error",
            code: "validation_error",
          });
        }
        nextPriority = b.priority as IssuePriority;
      }

      let nextScope: IssueScope | undefined;
      if (b.scope !== undefined) {
        if (
          typeof b.scope !== "string" ||
          !(ISSUE_SCOPES as readonly string[]).includes(b.scope)
        ) {
          throw badRequest(`Invalid scope '${String(b.scope)}'`, {
            error: "validation_error",
            code: "validation_error",
          });
        }
        nextScope = b.scope as IssueScope;
        if (targetIssue.conversationAgentId && nextScope !== "chat") {
          throw unprocessable("Conversation issues must keep scope 'chat'");
        }
        if (!targetIssue.conversationAgentId && nextScope === "chat") {
          throw unprocessable("Non-conversation issues cannot have scope 'chat'");
        }
        if (req.actor.type === "agent" && nextScope !== targetIssue.scope) {
          throw forbidden("Agents cannot change issue scope");
        }
      }

      let nextResultSchemaRef: string | null | undefined;
      if (b.resultSchema !== undefined) {
        if (b.resultSchema === null) {
          nextResultSchemaRef = null;
        } else if (typeof b.resultSchema === "string") {
          nextResultSchemaRef = await assertSchemaExists(
            db,
            targetIssue.companyId,
            b.resultSchema,
          );
        } else {
          throw badRequest("resultSchema must be a string or null", {
            error: "validation_error",
            code: "validation_error",
          });
        }
      }

      let nextProjectId: string | null | undefined;
      if (b.projectId !== undefined) {
        nextProjectId =
          b.projectId === null
            ? null
            : typeof b.projectId === "string"
              ? await resolveProjectReference(
                  db,
                  targetIssue.companyId,
                  b.projectId,
                  req.actor,
                )
              : undefined;
      }

      let nextAssigneeAgentId: string | null | undefined;
      if (b.assigneeAgentId !== undefined || b.for !== undefined) {
        nextAssigneeAgentId = await resolveAssigneeAgent(db, targetIssue.companyId, {
          assigneeAgentId:
            b.assigneeAgentId === null
              ? null
              : typeof b.assigneeAgentId === "string"
                ? b.assigneeAgentId
                : undefined,
          for: typeof b.for === "string" ? b.for : undefined,
        });
        // Work for another person's primary agent is theirs to assign, as on the ordinary issue update.
        if (nextAssigneeAgentId && nextAssigneeAgentId !== targetIssue.assigneeAgentId && !primaryAgentRuleAlwaysAllows(req.actor)) {
          await assertMayControlPrimaryAgent(db, req, { companyId: targetIssue.companyId, agentId: nextAssigneeAgentId }, "tasks:assign");
        }
      }

      const publications: ActivityPublication[] = [];
      const committedEvents: BoardEventView[] = [];

      const updatedView = await db.transaction(async (tx) => {
        // A move must read its project under the same lock as an ordinary edit.
        if (nextProjectId && newPrivateRootsDisabled()) {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${targetIssue.companyId}`}, 0))`);
        }
        const [locked] = await tx
          .select()
          .from(issues)
          .where(eq(issues.id, targetIssue.id))
          .for("update");
        if (!locked) {
          throw conflict("Issue disappeared during update");
        }

        const now = new Date();
        const updates: Partial<typeof issues.$inferInsert> = {
          updatedAt: now,
        };
        const statusChanging = nextStatus !== undefined && nextStatus !== locked.status;
        const assigneeChanging =
          nextAssigneeAgentId !== undefined && nextAssigneeAgentId !== locked.assigneeAgentId;
        if ((statusChanging || assigneeChanging) && locked.claimTokenHash !== null) {
          const claimToken = extractClaimToken(
            typeof b.claimToken === "string" ? b.claimToken : undefined,
            req.header("x-paperclip-claim-token") ?? undefined,
          );
          if (
            actor.principalType === "agent" &&
            !verifyClaimToken(locked.claimTokenHash, claimToken)
          ) {
            throw conflict("claim_lost", {
              code: "claim_lost",
              currentEpoch: Number(locked.claimEpoch ?? 0),
              status: locked.status,
            });
          }
          const leavesActiveClaim =
            (nextStatus !== undefined && nextStatus !== "in_progress") ||
            (nextAssigneeAgentId !== undefined &&
              nextAssigneeAgentId !== locked.claimHolderAgentId);
          if (leavesActiveClaim) {
            await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, locked.id);
            updates.claimEpoch = Number(locked.claimEpoch ?? 0) + 1;
            updates.claimTokenHash = null;
            updates.claimLeasedAt = null;
            updates.claimLeaseExpiresAt = null;
            updates.claimHolderAgentId = null;
            updates.claimHolderUserId = null;
            updates.claimHolderProfile = null;
          }
        }
        if (
          statusChanging &&
          (nextStatus === "in_progress" || nextStatus === "done")
        ) {
          const pauseHold = await issueTreeControlService(db).getActivePauseHoldGate(
            locked.companyId,
            locked.id,
          );
          if (pauseHold) {
            throw conflict("Issue tree is currently paused", {
              code: "issue_paused",
              holdId: pauseHold.holdId,
              rootIssueId: pauseHold.rootIssueId,
            });
          }
        }
        if (statusChanging && (nextStatus === "done" || nextStatus === "cancelled")) {
          await markMessageBoundary(tx, { issueId: locked.id, status: nextStatus, agentId: actor.agentId,
            runId: req.actor.runId, person: !actor.agentId });
        }
        if (nextStatus !== undefined) {
          updates.status = nextStatus;
          if (nextStatus === "in_progress" && !locked.startedAt) {
            updates.startedAt = now;
          } else if (nextStatus === "done" && !locked.completedAt) {
            updates.completedAt = now;
          } else if (nextStatus === "blocked") {
            updates.blockedTransitionAt = now;
          } else if (nextStatus === "cancelled" && !locked.cancelledAt) {
            updates.cancelledAt = now;
          }
        }
        if (nextPriority !== undefined) updates.priority = nextPriority;
        if (nextScope !== undefined) updates.scope = nextScope;
        if (nextResultSchemaRef !== undefined) {
          updates.resultSchemaRef = nextResultSchemaRef;
        }
        if (nextProjectId !== undefined) {
          await assertMoveAllowed(tx, locked, { projectId: nextProjectId });
          updates.projectId = nextProjectId;
          if (nextProjectId) {
            const [projRow] = await tx
              .select({ visibility: projects.visibility })
              .from(projects)
              .where(
                and(
                  eq(projects.id, nextProjectId),
                  eq(projects.companyId, locked.companyId),
                ),
              )
              .limit(1);
            if (projRow?.visibility === "private") {
              updates.visibility = "private";
              updates.privacyRootIssueId = locked.privacyRootIssueId ?? locked.id;
            }
          }
        }
        if (nextAssigneeAgentId !== undefined) {
          updates.assigneeAgentId = nextAssigneeAgentId;
        }
        if (typeof b.title === "string" && b.title.trim()) {
          updates.title = b.title.trim();
          // Fork: named by its caller, as in the issue PATCH; its next change is then a replaced title, not a provisional one.
          updates.titleNeedsGeneration = false;
        }
        if (b.description !== undefined) {
          updates.description =
            typeof b.description === "string" ? b.description : null;
        }

        const previousKv = (locked.kvLabels ?? {}) as Record<string, string>;
        if (labelPatch !== undefined) {
          updates.kvLabels = { ...previousKv, ...labelPatch };
        }

        const [saved] = await tx
          .update(issues)
          .set(updates)
          .where(eq(issues.id, locked.id))
          .returning();

        if (assigneeChanging) await moveWaitingMessages(tx, locked.id, saved!.assigneeAgentId);
        // A private project makes this channel-bearing task private; its former open channel path is withdrawn.
        // Fork: so is a replaced title.
        if ((locked.channelId && locked.visibility !== "private" && saved!.visibility === "private")
          || replacedTitleIsWithdrawn(locked, saved!.title)) {
          await recordTaskContentWithdrawn(tx, { companyId: locked.companyId, issueIds: [saved!.id] });
        }

        if (locked.channelId) {
          await tx
            .update(channels)
            .set({ lastActivityAt: now, updatedAt: now })
            .where(eq(channels.id, locked.channelId));
        }

        await logActivity(
          tx as unknown as Db,
          {
            companyId: locked.companyId,
            actorType: actor.principalType === "agent" ? "agent" : "user",
            actorId:
              actor.principalType === "agent"
                ? actor.agentId!
                : (actor.userId ?? "local-board"),
            agentId: actor.agentId,
            issueId: locked.id,
            responsibleUserIdOverride: actor.responsibleUserId,
            action: "issue.updated",
            entityType: "issue",
            entityId: locked.id,
            details: {
              identifier: locked.identifier,
              status: saved!.status,
              previousStatus: locked.status,
            },
          },
          publications,
        );

        let lastCursor: string | undefined;
        const identifier = saved!.identifier ?? saved!.id;

        if (labelPatch !== undefined) {
          const lblEvt = await appendBoardEvent(tx, {
            companyId: locked.companyId,
            type: "labels.changed",
            channelId: locked.channelId,
            channelPath,
            issueId: locked.id,
            identifier,
            actor,
            payload: {
              previous: previousKv,
              current: saved!.kvLabels,
            },
          });
          committedEvents.push(lblEvt);
          lastCursor = lblEvt.cursor;
        }

        if (locked.status === "backlog" && saved!.status === "todo") {
          const createdEvt = await appendBoardEvent(tx, {
            companyId: locked.companyId,
            type: "task.created",
            channelId: locked.channelId,
            channelPath,
            issueId: locked.id,
            identifier,
            actor,
            payload: { promotedFromBacklog: true },
          });
          committedEvents.push(createdEvt);
          lastCursor = createdEvt.cursor;

          if (!saved!.assigneeAgentId && !saved!.assigneeUserId) {
            const readiness = (
              await listIssueDependencyReadinessMap(
                tx as unknown as Db,
                locked.companyId,
                [locked.id],
                false,
              )
            ).get(locked.id);
            if (!readiness || readiness.isDependencyReady) {
              const readyEvt = await appendBoardEvent(tx, {
                companyId: locked.companyId,
                type: "task.ready",
                channelId: locked.channelId,
                channelPath,
                issueId: locked.id,
                identifier,
                actor,
                payload: { promotedFromBacklog: true },
              });
              committedEvents.push(readyEvt);
              lastCursor = readyEvt.cursor;
            }
          }
        }

        return loadHeadlessIssueView(tx, saved!.id, lastCursor);
      });

      for (const pub of publications) {
        publishActivity(pub);
      }
      for (const evt of committedEvents) {
        publishCommittedBoardEvent(evt);
      }
      if (nextStatus === "done") {
        await dispatchManagedChannelPoolsForCompletedIssueBestEffort(
          db,
          targetIssue.companyId,
          updatedView.id,
          updatedView.channelId,
          { heartbeat, actor },
        );
      } else if (
        updatedView.channelId &&
        (nextStatus === "todo" || nextStatus === "cancelled" || nextStatus === "blocked")
      ) {
        await dispatchManagedChannelPoolBestEffort(
          db,
          targetIssue.companyId,
          updatedView.channelId,
          { heartbeat, actor },
        );
      }

      res.json(updatedView);
    },
  );

  // Headless interceptor: GET /companies/:companyId/issues
  router.get(
    "/companies/:companyId/issues",
    async (req: Request, res: Response, next: NextFunction) => {
      const labelParams = toStringArray(req.query.label);
      const explicitHeadless = req.query.headless === "1" || req.query.headless === "true";
      const isHeadless =
        req.actor?.source !== "mcp_oauth" &&
        (explicitHeadless ||
          req.query.ready !== undefined ||
          req.query.after !== undefined ||
          req.query.assignee !== undefined ||
          req.query.project !== undefined ||
          labelParams.some((l) => l.includes("=")));

      if (!isHeadless) {
        next();
        return;
      }

      const companyId = req.params.companyId as string;
      const actor = await resolveHeadlessActor(db, req, companyId, {
        deploymentMode,
        requiredAction: "read",
      });

      const channelParam =
        typeof req.query.channel === "string" && req.query.channel.trim()
          ? req.query.channel
          : undefined;
      const statusFilters = toStringArray(req.query.status);
      const parsedLabelFilters = labelParams.map((expr) => {
        try {
          return parseLabelFilterExpr(expr);
        } catch (err) {
          throw badRequest(
            err instanceof Error ? err.message : `Invalid label filter "${expr}"`,
            { error: "invalid_label_filter", code: "invalid_label_filter" },
          );
        }
      });

      const readyFilter = req.query.ready === "true";
      const rawLimit =
        typeof req.query.limit === "string"
          ? Number.parseInt(req.query.limit, 10)
          : 50;
      const limit = Number.isFinite(rawLimit)
        ? Math.max(1, Math.min(200, rawLimit))
        : 50;

      // Resolve channel filter & accessible channels
      let channelIdsFilter: string[] | null = null;
      if (channelParam) {
        const norm = normalizeChannelPathOrThrow(channelParam, {
          allowSubtreePrefix: true,
        });
        enforceHeadlessScopes(actor, {
          action: "read",
          channelPath: norm.path,
        });
        const matchedChannels = await db
          .select()
          .from(channels)
          .where(
            and(
              eq(channels.companyId, companyId),
              isNull(channels.archivedAt),
              norm.isSubtreePrefix
                ? channelSubtreeCondition(norm.path)
                : eq(channels.path, norm.path),
            ),
          );

        if (!norm.isSubtreePrefix) {
          const exact = matchedChannels[0];
          if (!exact) {
            res.json({
              items: [],
              cursor: await getLatestCompanyEventCursor(db, companyId),
            });
            return;
          }
          await assertChannelAccess(db, exact, actor);
          channelIdsFilter = [exact.id];
        } else {
          const allowed: string[] = [];
          for (const ch of matchedChannels) {
            try {
              enforceHeadlessScopes(actor, { channelPath: ch.path });
            } catch {
              continue;
            }
            if (await canAccessChannel(db, ch, actor)) {
              allowed.push(ch.id);
            }
          }
          if (allowed.length === 0) {
            res.json({
              items: [],
              cursor: await getLatestCompanyEventCursor(db, companyId),
            });
            return;
          }
          channelIdsFilter = allowed;
        }
      }

      // Resolve project filter
      let projectIdFilter: string | null | undefined;
      if (typeof req.query.project === "string" && req.query.project.trim()) {
        projectIdFilter = await resolveProjectReference(
          db,
          companyId,
          req.query.project,
          req.actor,
        );
      }

      // Resolve assignee filter
      let assigneeFilterAgentId: string | null | undefined;
      let assigneeProfileFilter: string | null = null;
      if (
        typeof req.query.assignee === "string" &&
        req.query.assignee.trim()
      ) {
        const rawAssignee = req.query.assignee.trim();
        try {
          assigneeFilterAgentId = await resolveAssigneeAgent(db, companyId, {
            for: rawAssignee,
          });
        } catch {
          assigneeProfileFilter = rawAssignee.replace(/^@+/, "").toLowerCase();
        }
      }

      const readCondition = await resolveHeadlessIssueReadCondition(db, req);
      const conditions = [
        eq(issues.companyId, companyId),
        isNull(issues.hiddenAt),
        readCondition,
      ];
      if (channelIdsFilter) {
        conditions.push(inArray(issues.channelId, channelIdsFilter));
      } else {
        const companyChannels = await db
          .select()
          .from(channels)
          .where(and(eq(channels.companyId, companyId), isNull(channels.archivedAt)));
        const inaccessibleChannelIds = await findInaccessibleChannelIds(
          db,
          companyId,
          actor,
          companyChannels,
        );
        if (!allowsUnchanneledScope(actor)) {
          conditions.push(isNotNull(issues.channelId));
        }
        if (inaccessibleChannelIds.length > 0) {
          conditions.push(
            or(
              isNull(issues.channelId),
              notInArray(issues.channelId, inaccessibleChannelIds),
            )!,
          );
        }
      }
      if (statusFilters.length > 0) {
        conditions.push(inArray(issues.status, statusFilters));
      }
      if (readyFilter) {
        conditions.push(eq(issues.status, "todo"));
      }
      if (explicitHeadless && statusFilters.length === 0 && !readyFilter) {
        conditions.push(
          sql`NOT (${issues.scope} = 'channel' AND ${issues.status} = 'backlog' AND ${issues.assigneeAgentId} IS NULL AND ${issues.assigneeUserId} IS NULL)`,
        );
      }
      if (projectIdFilter !== undefined && projectIdFilter !== null) {
        conditions.push(eq(issues.projectId, projectIdFilter));
      }
      if (assigneeFilterAgentId) {
        conditions.push(eq(issues.assigneeAgentId, assigneeFilterAgentId));
      }
      if (assigneeProfileFilter) {
        conditions.push(sql`lower(${issues.createdByProfile}) = ${assigneeProfileFilter}`);
      }
      if (readyFilter) {
        conditions.push(isNull(issues.assigneeAgentId));
        conditions.push(isNull(issues.assigneeUserId));
        conditions.push(isNull(issues.conversationAgentId));
        conditions.push(isNull(issues.claimTokenHash));
        conditions.push(isNull(issues.claimLeaseExpiresAt));
        conditions.push(
          sql`NOT EXISTS (
            SELECT 1
            FROM ${issueRelations} ir
            INNER JOIN ${issues} bi ON bi.id = ir.issue_id
            WHERE ir.company_id = ${issues.companyId}
              AND ir.related_issue_id = ${issues.id}
              AND ir.type = 'blocks'
              AND bi.status <> 'done'
          )`,
        );
      }
      for (const expr of parsedLabelFilters) {
        conditions.push(buildSqlIssueLabelFilterCondition(expr));
      }

      if (typeof req.query.after === "string" && req.query.after.trim()) {
        const afterTrimmed = req.query.after.trim();
        const afterSeq = parseEventCursor(afterTrimmed);
        if (afterSeq !== null) {
          const eventRows = await db
            .selectDistinct({ issueId: boardEvents.issueId })
            .from(boardEvents)
            .where(
              and(
                eq(boardEvents.companyId, companyId),
                gt(boardEvents.seq, afterSeq),
              ),
            );
          const matchingIds = eventRows
            .map((r) => r.issueId)
            .filter((id): id is string => Boolean(id));
          if (matchingIds.length === 0) {
            res.json({
              items: [],
              cursor: await getLatestCompanyEventCursor(db, companyId),
            });
            return;
          }
          conditions.push(inArray(issues.id, matchingIds));
        } else if (isUuidLike(afterTrimmed)) {
          const refIssue = await resolveIssueByIdOrIdentifier(
            db,
            afterTrimmed,
            companyId,
          );
          conditions.push(gt(issues.createdAt, refIssue.createdAt));
        } else {
          const parsedDate = Date.parse(afterTrimmed);
          if (!Number.isFinite(parsedDate)) {
            throw badRequest(`Invalid 'after' cursor '${afterTrimmed}'`, {
              error: "invalid_cursor",
              code: "invalid_cursor",
            });
          }
          conditions.push(gt(issues.updatedAt, new Date(parsedDate)));
        }
      }

      const snapshotCursor = await getLatestCompanyEventCursor(db, companyId);

      const rawCandidateRows = await db
        .select()
        .from(issues)
        .where(and(...conditions))
        .orderBy(desc(issues.createdAt), desc(issues.id))
        .limit(limit);

      let candidateRows = rawCandidateRows;
      if (readyFilter && rawCandidateRows.length > 0) {
        const readinessMap = await listIssueDependencyReadinessMap(
          db,
          companyId,
          rawCandidateRows.map((row) => row.id),
          false,
        );
        candidateRows = rawCandidateRows.filter(
          (row) => readinessMap.get(row.id)?.isDependencyReady !== false,
        );
      }

      const items = await loadHeadlessIssueViews(db, candidateRows);
      res.json({ items, cursor: snapshotCursor });
    },
  );

  // Headless interceptor: GET /issues/:id
  router.get(
    "/issues/:id",
    async (req: Request, res: Response, next: NextFunction) => {
      const explicitThreadView = req.query.view === "thread";
      const isBrowserRequest =
        Boolean(req.header("referer")) || Boolean(req.header("sec-fetch-mode"));

      let targetIssue: Awaited<ReturnType<typeof resolveIssueCommentTarget>>;
      try {
        targetIssue = await resolveIssueCommentTarget(
          db,
          req.params.id as string,
        );
      } catch {
        next();
        return;
      }

      const isRestrictedBoardKey = isRestrictedBoardKeyRequest(req);

      if (!explicitThreadView && !isRestrictedBoardKey && targetIssue.channelId === null) {
        next();
        return;
      }

      const actor = await resolveHeadlessActor(db, req, targetIssue.companyId, {
        deploymentMode,
        requiredAction: "read",
      });
      await assertCanonicalIssueAccess(db, req, targetIssue, "issue:read");
      await assertIssueChannelScopeAccess(db, targetIssue, actor);

      if (!explicitThreadView && (isBrowserRequest || req.actor?.source === "mcp_oauth")) {
        next();
        return;
      }

      const [issueView, commentRows, interactionRows, latestCursor] =
        await Promise.all([
          loadHeadlessIssueView(db, targetIssue.id),
          db
            .select()
            .from(issueComments)
            .where(
              and(
                eq(issueComments.issueId, targetIssue.id),
                isNull(issueComments.deletedAt),
              ),
            )
            .orderBy(asc(issueComments.createdAt), asc(issueComments.id)),
          db
            .select()
            .from(issueThreadInteractions)
            .where(eq(issueThreadInteractions.issueId, targetIssue.id))
            .orderBy(
              asc(issueThreadInteractions.createdAt),
              asc(issueThreadInteractions.id),
            ),
          getLatestCompanyEventCursor(db, targetIssue.companyId),
        ]);

      const identifier = issueView.identifier;
      const cards = actor.principalType === "agent"
        ? await withholdHeldAnswers(db, targetIssue.companyId, interactionRows) : interactionRows;
      const detail: ThreadDetailView = {
        kind: "thread",
        issue: issueView,
        comments: commentRows.map((c) =>
          serializeCommentView(c, identifier, issueView.cursor),
        ),
        interactions: cards.map((i) =>
          mapInteractionRowToView(i, identifier, issueView.cursor),
        ),
        cursor: latestCursor,
      };

      res.json(detail);
    },
  );

  return router;
}
