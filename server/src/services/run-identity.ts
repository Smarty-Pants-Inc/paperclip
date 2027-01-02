import { readTaskRetryIntent, readTaskRetryBoardMessageOrigin } from "./task-retry.js";
import { and, asc, desc, eq, getTableColumns, inArray, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  heartbeatRuns,
  heartbeatRunEvents,
  issueComments,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  runIdentityContexts,
  type Db,
} from "@paperclipai/db";
import { conflict, forbidden, HttpError } from "../errors.js";
import { assertAgentRunWriteAllowed } from "../agent-run-cancellation.js";
import { notifyChatRunMilestones } from "./chat-run-milestone-notifications.js";
import { boundRunIssueId, boundRunIssueIdSql, runTaskContextColumn } from "./run-task-binding.js";
import { AnsweredAfterThisTurnError, answeredAfterThisTurn, personOfMessage } from "./answered-after-turn.fork.js";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { queuedInteractionId } from "./queued-interaction-response.js";
import { runsForTaskPerson } from "./acts-during-save.fork.js";
import { preparesTakenOverRun } from "./takeover-preparation.fork.js";

/** Resolve an explicit click from persisted receipts, never caller context or message authors. */
export async function explicitOperatorRunIdentity(
  executor: Pick<Db, "select">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId">,
) {
  const [request] = run.wakeupRequestId ? await executor.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
  )) : [];
  if (request?.payload?.manualUserWake === true) {
    if (request.requestedByActorType !== "user" || !request.requestedByActorId) {
      throw forbidden("Manual wake requires an authenticated user");
    }
    return { actorId: request.requestedByActorId, cause: "manual_user_wake" };
  }
  const prefix = "queued-comment-interrupt:";
  if (!request?.idempotencyKey?.startsWith(prefix)) return null;
  const queueId = request.idempotencyKey.slice(prefix.length);
  // The key only locates a candidate. The consumed queue, actor, run, company,
  // agent, task, and delivered messages must all independently agree.
  if (!isUuidLike(queueId)) {
    throw forbidden("Queued-message interrupt authority is unavailable");
  }
  const [receipt] = await executor.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, queueId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.status, "coalesced"),
  ));
  const marker = receipt?.payload?.queuedCommentInterrupt;
  const actorId = marker && typeof marker === "object" && "actorId" in marker ? marker.actorId : null;
  if (typeof actorId !== "string" || !actorId || !receipt ||
      receipt.payload?.issueId !== run.contextSnapshot?.issueId ||
      request.requestedByActorType !== "user" || request.requestedByActorId !== actorId) {
    throw forbidden("Queued-message interrupt authority is unavailable");
  }
  const ids = queuedCommentIdsFromWakePayload(receipt.payload);
  if (!ids.length) {
    const interactionId = queuedInteractionId(receipt.payload);
    const [interaction] = interactionId && run.contextSnapshot?.interactionId === interactionId
      ? await executor.select({ resolvedByUserId: issueThreadInteractions.resolvedByUserId })
        .from(issueThreadInteractions).where(and(
          eq(issueThreadInteractions.id, interactionId), eq(issueThreadInteractions.companyId, run.companyId),
          eq(issueThreadInteractions.issueId, String(run.contextSnapshot.issueId)),
          eq(issueThreadInteractions.status, String(receipt.payload?.interactionStatus)),
        ))
      : [];
    if (!interaction || interaction.resolvedByUserId !== actorId) {
      throw forbidden("Queued-message interrupt authority is unavailable");
    }
    return { actorId, cause: "queued_comment_interrupt" };
  }
  const deliveredIds = queuedCommentIdsFromRunContext(run.contextSnapshot);
  if (!ids.every(id => deliveredIds.includes(id))) {
    throw forbidden("Queued-message interrupt authority is unavailable");
  }
  return { actorId, cause: "queued_comment_interrupt" };
}

export type RunIdentityContext = typeof runIdentityContexts.$inferSelect;

/** Only the recipient's completed connection action authorizes a handoff. */
function acceptedConnectionRecipient(interaction: Pick<typeof issueThreadInteractions.$inferSelect,
  "kind" | "status" | "resolvedByAgentId" | "resolvedByUserId" | "addresseeUserId" | "result"
> | undefined): string | null {
  return interaction?.kind === "connection_intent"
    && interaction.status === "accepted"
    && !interaction.resolvedByAgentId
    && interaction.resolvedByUserId === interaction.addresseeUserId
    && interaction.result?.outcome === "connected"
    && "connectionId" in interaction.result
    && typeof interaction.result.connectionId === "string"
    ? interaction.addresseeUserId : null;
}

function assertRunTaskIdentity(run: {
  nativeIssueId?: string | null;
  issueId?: string | null;
  contextSnapshot?: Record<string, unknown> | null;
} | undefined) {
  const issueId = run?.nativeIssueId ?? run?.issueId ?? run?.contextSnapshot?.issueId ?? run?.contextSnapshot?.taskId;
  const legacyIssueId = run?.contextSnapshot?.issueId ?? run?.contextSnapshot?.taskId;
  if ([issueId, legacyIssueId].some(id => id !== undefined && id !== null &&
      (typeof id !== "string" || !isUuidLike(id)))) {
    throw forbidden("Run task identity is invalid");
  }
  return issueId;
}
type Executor = Pick<Db, "select" | "insert" | "update">;

/**
 * Lock the task before the run, matching task mutation ordering. Identity
 * operations do not change parent keys: NO KEY UPDATE still serializes writers
 * and steering, while allowing audit inserts to check their foreign keys.
 * FOR UPDATE can deadlock with an append that holds KEY SHARE on the run and
 * then checks the task while identity capture holds the task and waits on the run.
 */
export async function lockIdentityTask(
  executor: Pick<Db, "select">,
  companyId: string,
  runId: string,
) {
  const [run] = await executor
    .select({
      contextSnapshot: runTaskContextColumn,
      nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId,
    })
    .from(heartbeatRuns)
    .where(
      and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)),
    );
  const issueId = assertRunTaskIdentity(run);
  if (typeof issueId === "string")
    await executor
      .select({ id: issues.id })
      .from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)))
      .for("no key update");
}

async function append(
  executor: Executor,
  input: {
    companyId: string;
    runId: string;
    responsibleUserId: string | null;
    messageId?: string | null;
    parentContextId?: string | null;
    cause: string;
    correlationId: string;
    status?: "accepted" | "pending";
  },
  options?: {
    deferActivate?: boolean;
    existingByCorrelationId?: Map<string, RunIdentityContext>;
    nextRevision?: number;
    knownIssueId?: string | null;
  },
): Promise<{ context: RunIdentityContext; created: boolean }> {
  const existing = options?.existingByCorrelationId
    ? options.existingByCorrelationId.get(input.correlationId)
    : (
        await executor
          .select()
          .from(runIdentityContexts)
          .where(
            and(
              eq(runIdentityContexts.runId, input.runId),
              eq(runIdentityContexts.correlationId, input.correlationId),
            ),
          )
      )[0];
  if (existing) return { context: existing, created: false };
  const revision =
    typeof options?.nextRevision === "number"
      ? options.nextRevision
      : (
          (
            await executor
              .select()
              .from(runIdentityContexts)
              .where(eq(runIdentityContexts.runId, input.runId))
              .orderBy(desc(runIdentityContexts.revision))
              .limit(1)
          )[0]?.revision ?? 0
        ) + 1;
  const [created] = await executor
    .insert(runIdentityContexts)
    .values({
      ...input,
      revision,
      acceptedAt: input.status === "pending" ? null : new Date(),
    })
    .returning();
  if (!created) throw new Error("Failed to persist run identity");
  options?.existingByCorrelationId?.set(created.correlationId, created);
  if (created.status === "accepted" && !options?.deferActivate) {
    await activate(
      executor,
      created,
      options && "knownIssueId" in options
        ? { knownIssueId: options.knownIssueId }
        : undefined,
    );
  }
  return { context: created, created: true };
}

async function activate(
  executor: Executor,
  context: RunIdentityContext,
  options?: { knownIssueId?: string | null },
) {
  const knownIssueIdProvided = Boolean(options && "knownIssueId" in options);
  const bindingIssueId = knownIssueIdProvided
    ? options?.knownIssueId ?? null
    : (
        await executor
          .select({ issueId: boundRunIssueIdSql() })
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.id, context.runId),
              eq(heartbeatRuns.companyId, context.companyId),
            ),
          )
      )[0]?.issueId ?? null;
  if (bindingIssueId) {
    await notifyChatRunMilestones(executor, { companyId: context.companyId, issueId: bindingIssueId });
  }
  const [run] = await executor
    .update(heartbeatRuns)
    .set({
      responsibleUserId: context.responsibleUserId,
      activeIdentityContextId: context.id,
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(heartbeatRuns.id, context.runId),
        eq(heartbeatRuns.companyId, context.companyId),
      ),
    )
    .returning({
      nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId,
      contextSnapshot: runTaskContextColumn,
    });
  const issueId = knownIssueIdProvided
    ? options?.knownIssueId ?? null
    : run
      ? boundRunIssueId(run)
      : null;
  if (typeof issueId === "string")
    await executor
      .update(issues)
      .set({ continuationIdentityContextId: context.id })
      .where(
        and(eq(issues.id, issueId), eq(issues.companyId, context.companyId)),
      );
}

/** Called only for newly dispatched runs. Historical rows are never backfilled. */
export async function initializeRunIdentity(
  db: Db,
  input: {
    companyId: string;
    runId: string;
    responsibleUserId: string | null;
    messageIds?: string[];
    issueId?: string | null;
    interactionId?: string | null;
    parentRunId?: string | null;
    parentContextId?: string | null;
    cause: string;
  },
) {
  return db.transaction(async (tx) => {
    await lockIdentityTask(tx, input.companyId, input.runId);
    const [run] = await tx
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, input.runId),
          eq(heartbeatRuns.companyId, input.companyId),
        ),
      )
      .for("no key update");
    if (!run) throw forbidden("Run identity does not belong to this company");
    if (run.activeIdentityContextId) {
      const [current] = await tx
        .select()
        .from(runIdentityContexts)
        .where(eq(runIdentityContexts.id, run.activeIdentityContextId));
      return current!;
    }
    const operatorIdentity = await explicitOperatorRunIdentity(tx, run);
    let retryOrigin: string | null = null;
    const retryId = run.contextSnapshot?.taskRetryRequestId;
    if (typeof retryId === "string") {
      const [receipt] = await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, retryId), eq(agentWakeupRequests.companyId, input.companyId),
        eq(agentWakeupRequests.agentId, run.agentId)));
      const retry = readTaskRetryIntent(receipt?.payload);
      if (run.contextSnapshot?.boardMessageRetry === true || retry?.boardMessageOrigin) {
        if (!retry?.boardMessageOrigin) throw forbidden("This saved message can no longer be retried safely. Send a new message on the task to continue from saved work.");
        const [dispatch] = run.wakeupRequestId ? await tx.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, input.companyId),
          eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
          eq(agentWakeupRequests.status, "claimed"), eq(agentWakeupRequests.reason, "task_retry"),
          eq(agentWakeupRequests.idempotencyKey, `task-retry-dispatch:${receipt!.id}`),
          eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, retry.actorId))) : [];
        const [task] = input.issueId ? await tx.select({ id: issues.id }).from(issues).where(and(
          eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), eq(issues.assigneeAgentId, run.agentId),
          eq(issues.executionRunId, run.id))) : [];
        const origin = input.issueId && run.status === "running" && task && dispatch &&
          [run.issueId, run.nativeIssueId, run.contextSnapshot?.issueId, run.contextSnapshot?.taskId]
            .every(id => id === null || id === undefined || id === input.issueId) && receipt!.runId === run.id && receipt!.status === "coalesced" &&
          receipt!.reason === "task_retry" && receipt!.requestedByActorType === "user" &&
          run.contextSnapshot?.previousRunId === retry.sourceRunId && retry.generationId === receipt!.id && !retry.chatActionId && !retry.canonicalIntentId &&
          receipt!.payload?.issueId === input.issueId && retry.actorId === receipt!.requestedByActorId &&
          await readTaskRetryBoardMessageOrigin(tx as unknown as Db, { companyId: input.companyId, issueId: input.issueId,
            agentId: run.agentId, sourceRunId: retry.sourceRunId, actorId: retry.actorId });
        if (!origin || origin.commentId !== retry.boardMessageOrigin.commentId ||
            origin.identityContextId !== retry.boardMessageOrigin.identityContextId) {
          throw forbidden("This saved message can no longer be retried safely. Send a new message on the task to continue from saved work.");
        }
        retryOrigin = origin.identityContextId;
      }
    }
    const snapshotRetryRunId = run.contextSnapshot?.retryOfRunId;
    const retryRunId = run.retryOfRunId ?? (
      typeof snapshotRetryRunId === "string" ? snapshotRetryRunId.trim() || null : null
    );
    const isRetry = retryRunId !== null || retryOrigin !== null;
    const parentRunId = retryRunId ?? input.parentRunId;
    const [parent] = parentRunId
      ? await tx
          .select()
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.id, parentRunId),
              eq(heartbeatRuns.companyId, input.companyId),
            ),
          )
      : [];
    const [interaction] =
      input.interactionId && input.issueId
        ? await tx
            .select()
            .from(issueThreadInteractions)
            .where(
              and(
                eq(issueThreadInteractions.id, input.interactionId),
                eq(issueThreadInteractions.companyId, input.companyId),
                eq(issueThreadInteractions.issueId, input.issueId),
              ),
            )
        : [];
    const retryContextId = retryOrigin ?? (isRetry ? parent?.activeIdentityContextId : null);
    // A preparation failure can precede identity initialization. An ordinary
    // retry retains its stored person when available, or the caller's existing
    // responsible-user resolution. It never replays a connection handoff.
    const uninitializedRetryUserId = isRetry && !retryContextId
      ? parent?.responsibleUserId : null;
    if (!operatorIdentity && isRetry && !retryContextId && interaction?.kind === "connection_intent")
      throw forbidden("Originating execution identity is unavailable");
    // An ordinary approval keeps its saved origin when preparation failed
    // before the previous run accepted an identity. A stored retry context
    // still wins after initialization or later accepted steering.
    const parentId = operatorIdentity ? null : (
      retryContextId ?? interaction?.sourceIdentityContextId
      // Fork: an act that waited for a save doesn't take on the person who spoke last.
      ?? (isRetry || await runsForTaskPerson(tx, run) ? null : input.parentContextId ?? parent?.activeIdentityContextId)
    );
    const [origin] = parentId
      ? await tx
          .select()
          .from(runIdentityContexts)
          .where(
            and(
              eq(runIdentityContexts.id, parentId),
              eq(runIdentityContexts.companyId, input.companyId),
              eq(runIdentityContexts.status, "accepted"),
            ),
          )
      : [];
    if (parentId && !origin)
      throw forbidden("Originating execution identity is unavailable");
    const connectionRecipient = acceptedConnectionRecipient(interaction);
    const identity = operatorIdentity
      ? { responsibleUserId: operatorIdentity.actorId, cause: operatorIdentity.cause }
      : !isRetry && connectionRecipient && origin?.responsibleUserId !== connectionRecipient
        ? { responsibleUserId: connectionRecipient, cause: "connection_handoff" }
        : {
          responsibleUserId: origin ? origin.responsibleUserId : uninitializedRetryUserId ?? input.responsibleUserId,
          cause: origin?.cause === "company_default" ? "company_default" : input.cause,
        };
    const existingContexts = await tx
      .select()
      .from(runIdentityContexts)
      .where(eq(runIdentityContexts.runId, input.runId));
    const existingByCorrelationId = new Map(
      existingContexts.map((row) => [row.correlationId, row]),
    );
    let nextRevision =
      existingContexts.reduce((max, row) => Math.max(max, row.revision), 0) + 1;
    let latestCreated: RunIdentityContext | null = null;

    const dispatchResult = await append(
      tx,
      {
        companyId: input.companyId,
        runId: input.runId,
        ...identity,
        parentContextId: origin?.id ?? null,
        correlationId: "dispatch",
      },
      {
        deferActivate: true,
        existingByCorrelationId,
        nextRevision,
      },
    );
    let current = dispatchResult.context;
    if (dispatchResult.created) {
      nextRevision = current.revision + 1;
      latestCreated = current;
    }
    const ids = [...new Set(input.messageIds ?? [])];
    const comments =
      ids.length && input.issueId
        ? await tx
            .select()
            .from(issueComments)
            .where(
              and(
                eq(issueComments.companyId, input.companyId),
                eq(issueComments.issueId, input.issueId),
                inArray(issueComments.id, ids),
              ),
            )
        : [];
    for (const id of ids) {
      const comment = comments.find((c) => c.id === id);
      if (!comment?.authorUserId) continue;
      const messageResult = await append(
        tx,
        {
          companyId: input.companyId,
          runId: input.runId,
          responsibleUserId: operatorIdentity?.actorId ?? comment.authorUserId,
          messageId: id,
          parentContextId: current.id,
          cause: operatorIdentity?.cause ?? "instruction",
          correlationId: `message:${id}`,
        },
        {
          deferActivate: true,
          existingByCorrelationId,
          nextRevision,
        },
      );
      current = messageResult.context;
      if (messageResult.created) {
        nextRevision = current.revision + 1;
        latestCreated = current;
      }
    }
    if (latestCreated && latestCreated.status === "accepted") {
      await activate(tx, latestCreated, { knownIssueId: boundRunIssueId(run) });
    }
    return current;
  });
}

/** Caller holds the task and run row locks, in that order. Reserve before delivery so acquisitions cannot guess. */
export async function prepareSteeredIdentity(
  executor: Executor,
  input: {
    companyId: string;
    runId: string;
    messageId: string;
    issueId: string;
    source?: "comment" | "interaction";
  },
) {
  const [run] = await executor
    .select()
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.id, input.runId),
        eq(heartbeatRuns.companyId, input.companyId),
      ),
    );
  const [comment] = input.source === "interaction" ? [] : await executor
    .select()
    .from(issueComments)
    .where(
      and(
        eq(issueComments.id, input.messageId),
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, input.issueId),
      ),
    );
  const [interaction] = input.source === "interaction" ? await executor.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.id, input.messageId),
    eq(issueThreadInteractions.companyId, input.companyId),
    eq(issueThreadInteractions.issueId, input.issueId),
    inArray(issueThreadInteractions.status, ["accepted", "answered", "rejected"]),
  )) : [];
  // An agent message is input, not a transfer of human authority. Preserve
  // the receiving execution's identity instead of treating the sender as a user.
  const agentAuthored = comment?.authorType === "agent" && Boolean(comment.authorAgentId);
  const responsibleUserId = agentAuthored ? run?.responsibleUserId ?? null : interaction?.resolvedByUserId ?? comment?.authorUserId;
  if (!run || (!agentAuthored && !responsibleUserId))
    throw forbidden("Steering requires an authenticated message author");
  if (
    run.status !== "running" ||
    boundRunIssueId(run) !== input.issueId
  ) {
    throw conflict("Steering targets a different or inactive execution");
  }
  return (await append(executor, {
    companyId: input.companyId,
    runId: input.runId,
    responsibleUserId: responsibleUserId ?? null,
    messageId: input.messageId,
    parentContextId: run.activeIdentityContextId,
    cause: "steering",
    correlationId: `${input.source === "interaction" ? "interaction" : "message"}:${input.messageId}`,
    status: "pending",
  })).context;
}

export class PendingSteeredIdentityError extends HttpError {
  constructor(readonly pendingMessageId: string | null) {
    super(409, "A prior steering acknowledgement must be reconciled first");
  }
}

/**
 * Fork: one reservation of a message's place, under one owner of the run. The same message can be reserved again, and keeps the id:
 * `version` is the row's own, which every write to it changes.
 */
export type ReservedPlace = { version: string; owner: string };
export const placeVersion = sql<string>`run_identity_contexts.xmin::text`;
export const runOwner = sql<string>`concat_ws(':', ${nativeRunFinalizations.controllerBootId}, ${nativeRunFinalizations.controllerGeneration})`;

/** The caller holds the locks of the task and the run: whether the place is still the one that was reserved, and the run still has its owner. */
export async function isSamePlace(tx: Pick<Db, "select">, context: Pick<RunIdentityContext, "id" | "runId">, place: ReservedPlace, anyOwner = false): Promise<boolean> {
  const [now] = await tx.select({ status: runIdentityContexts.status, version: placeVersion }).from(runIdentityContexts).where(eq(runIdentityContexts.id, context.id)).for("update");
  if (now?.status !== "pending" || now.version !== place.version) return false;
  if (anyOwner) return true;
  const [held] = await tx.select({ owner: runOwner }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, context.runId));
  return (held?.owner ?? "") === place.owner;
}

/** Fork: the places that this process has just made. A place that was there before can belong to a message that is already on its way. */
const placedHere = new WeakMap<RunIdentityContext, ReservedPlace>();
export const placedByCaller = (context: RunIdentityContext) => placedHere.has(context);
/** Its run can have gone to the next owner meanwhile, which gave the message its place anew. `anyOwner`: the caller knows that nobody has sent it. */
export async function isStillCallersPlace(tx: Pick<Db, "select">, context: RunIdentityContext, anyOwner = false): Promise<boolean> {
  const place = placedHere.get(context);
  return place !== undefined && isSamePlace(tx, context, place, anyOwner);
}
async function rememberPlace(tx: Pick<Db, "select">, context: RunIdentityContext) {
  const [place] = await tx.select({ version: placeVersion, owner: runOwner }).from(runIdentityContexts)
    .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, runIdentityContexts.runId)).where(eq(runIdentityContexts.id, context.id));
  if (place) placedHere.set(context, place);
}

type IdentityTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type ReserveSteeredIdentityOptions = {
  beforeReserve?: (executor: IdentityTransaction, run: typeof heartbeatRuns.$inferSelect) => Promise<void>;
  expectedTurnId?: string;
};

export async function reserveSteeredIdentity(
  db: Db,
  input: Parameters<typeof prepareSteeredIdentity>[1],
  options?: ReserveSteeredIdentityOptions,
) {
  return db.transaction(async (tx) => {
    await lockIdentityTask(tx, input.companyId, input.runId);
    return reserveSteeredIdentityWithTaskLock(tx, input, options);
  });
}

export async function reserveSteeredIdentityWithTaskLock(
  tx: IdentityTransaction,
  input: Parameters<typeof prepareSteeredIdentity>[1],
  options?: ReserveSteeredIdentityOptions,
) {
  const [run] = await tx
    .select()
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.id, input.runId),
        eq(heartbeatRuns.companyId, input.companyId),
      ),
    )
    .for("no key update");
  if (run) await options?.beforeReserve?.(tx, run);
  if (run) await refuseForItsOwnTurn(tx, run, input);
  // Processes started before the broker rollout keep their original environment.
  if (!run?.activeIdentityContextId) return null;
  const [pending] = await tx
    .select()
    .from(runIdentityContexts)
    .where(
      and(
        eq(runIdentityContexts.runId, run.id),
        eq(runIdentityContexts.status, "pending"),
      ),
    )
    .limit(1);
  if (pending && pending.messageId !== input.messageId) {
    if (await storedSteeringAcknowledgement(tx, pending, options?.expectedTurnId))
      await acceptSteeredIdentity(tx, pending);
    else
      throw new PendingSteeredIdentityError(pending.messageId);
  }
  const [existing] = await tx
    .select()
    .from(runIdentityContexts)
    .where(
      and(
        eq(runIdentityContexts.runId, run.id),
        eq(runIdentityContexts.messageId, input.messageId),
        eq(runIdentityContexts.status, "accepted"),
      ),
    );
  if (existing) return existing;
  const context = await prepareSteeredIdentity(tx, input), first = pending?.messageId !== input.messageId;
  if (context.status === "rejected") {
    // Fork: refused, and still on record as sent into this run: it waits for the next one. Nobody would ever settle a second reservation.
    if (await onRecordAsSent(tx, run, input.messageId)) throw new PendingSteeredIdentityError(null);
    await tx
      .update(runIdentityContexts)
      .set({ status: "pending" })
      .where(eq(runIdentityContexts.id, context.id));
    const again = { ...context, status: "pending" as const };
    await rememberPlace(tx, again);
    return again;
  }
  if (first) await rememberPlace(tx, context);
  return context;
}

/** Fork: asked where the sending is put on record: another call can have given the place back since it was reserved. */
export async function keepsSteeredPlace(tx: Pick<Db, "select">, context: RunIdentityContext | null): Promise<boolean> {
  if (!context) return true;
  return await keptPlace(tx, context) !== undefined;
}
/** The version of that place, for the record of the sending. */
export async function keptPlace(tx: Pick<Db, "select">, context: RunIdentityContext): Promise<string | undefined> {
  const [now] = await tx.select({ status: runIdentityContexts.status, version: placeVersion }).from(runIdentityContexts).where(eq(runIdentityContexts.id, context.id));
  return now?.status === "pending" || now?.status === "accepted" ? now.version : undefined;
}

/** `place`: also counts a GitHub comment that is being sent with this very reservation of its place. */
export async function onRecordAsSent(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect, messageId: string, place?: string) {
  const sends = run.resultJson?.automaticSteeringSends;
  if (Array.isArray(sends) && sends.some(send => send?.commentId === messageId && send.state === "pending")) return true;
  const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    or(sql`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${messageId}::text->>'targetRunId' = ${run.id}`,
      place ? sql`${agentWakeupRequests.payload}->'githubSteering' @> (select jsonb_build_object('identityId', id, 'place', xmin::text) from run_identity_contexts where id = ${place})` : undefined))).limit(1);
  return wake !== undefined;
}

/**
 * Fork: every message on its way into a running turn passes here, under the lock of its task. One that was let in before is not
 * asked about again: the Runner can have it already.
 */
async function refuseForItsOwnTurn(tx: IdentityTransaction, run: typeof heartbeatRuns.$inferSelect, input: Parameters<typeof prepareSteeredIdentity>[1]) {
  const [letIn] = await tx.select({ id: runIdentityContexts.id }).from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, run.id),
    eq(runIdentityContexts.messageId, input.messageId), inArray(runIdentityContexts.status, ["pending", "accepted"]))).limit(1);
  // A run without an identity of its own keeps the receipt only.
  if (letIn || (run.resultJson?.queuedSteeringAcknowledgements as Record<string, { status?: unknown }> | undefined)?.[input.messageId]?.status === "acknowledged") return;
  const person = await steeringAuthor(tx, input);
  // The Runner's receipt can be there before the queue has it. Then this settles it.
  if (await answeredAfterThisTurn(tx, run, input.issueId, person) && !await storedSteeringAcknowledgement(tx, { companyId: run.companyId, runId: run.id, messageId: input.messageId }))
    throw new AnsweredAfterThisTurnError();
}

/** The person whose message or answer it is; nobody for an agent's message, which works for the run's person. */
async function steeringAuthor(tx: IdentityTransaction, input: Parameters<typeof prepareSteeredIdentity>[1]): Promise<string | null> {
  if (input.source === "interaction") {
    const [answer] = await tx.select({ person: issueThreadInteractions.resolvedByUserId }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.id, input.messageId), eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId)));
    return answer?.person ?? null;
  }
  const [comment] = await tx.select({ authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId, authorType: issueComments.authorType }).from(issueComments).where(and(
    eq(issueComments.id, input.messageId), eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId)));
  return personOfMessage(comment);
}

export async function rejectSteeredIdentity(
  db: Executor,
  context: RunIdentityContext,
) {
  await db
    .update(runIdentityContexts)
    .set({ status: "rejected" })
    .where(
      and(
        eq(runIdentityContexts.id, context.id),
        eq(runIdentityContexts.status, "pending"),
      ),
    );
}

/** Accept within the caller's task/run transaction; standalone recovery uses reconcileSteeredIdentity. */
export async function acceptSteeredIdentity(
  executor: Executor,
  context: RunIdentityContext,
) {
  // A replay must not reactivate a historical identity after later instructions.
  const [accepted] = await executor
    .update(runIdentityContexts)
    .set({ status: "accepted", acceptedAt: new Date() })
    .where(
      and(
        eq(runIdentityContexts.id, context.id),
        eq(runIdentityContexts.status, "pending"),
      ),
    )
    .returning();
  if (accepted) await activate(executor, accepted);
}

const runIdentityFields = {
  id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
  status: heartbeatRuns.status, responsibleUserId: heartbeatRuns.responsibleUserId,
  activeIdentityContextId: heartbeatRuns.activeIdentityContextId,
};

export const runIdentityTaskFields = {
  ...runIdentityFields, nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
  wakeupRequestId: heartbeatRuns.wakeupRequestId,
  contextSnapshot: sql<Record<string, unknown> | null>`case when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
    then jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId',
      'taskId', ${heartbeatRuns.contextSnapshot}->'taskId',
      'conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration',
      'paperclipSkillTest', ${heartbeatRuns.contextSnapshot}->'paperclipSkillTest') else null end`,
};

export const runIdentityBrokerFields = {
  ...runIdentityFields, invocationSource: heartbeatRuns.invocationSource,
  contextSnapshot: sql<Record<string, unknown> | null>`case when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
    then jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId',
      'projectId', ${heartbeatRuns.contextSnapshot}->'projectId', 'routineId', ${heartbeatRuns.contextSnapshot}->'routineId',
      'responsibleUserId', ${heartbeatRuns.contextSnapshot}->'responsibleUserId',
      'responsible_user_id', ${heartbeatRuns.contextSnapshot}->'responsible_user_id',
      'paperclipIssue', case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->'paperclipIssue') = 'object'
        then jsonb_build_object('id', ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->'id',
          'projectId', ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->'projectId',
          'responsibleUserId', ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->'responsibleUserId',
          'responsible_user_id', ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->'responsible_user_id') else null end)
    else null end`,
};

const runIdentityProjectFields = {
  ...runIdentityTaskFields, runtimeMode: heartbeatRuns.runtimeMode,
  runnerProfileJson: sql<Record<string, unknown> | null>`case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object'
    then case when ${heartbeatRuns.runnerProfileJson} ? 'nativeExecutionInput'
      then jsonb_build_object('nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput')
      else '{}'::jsonb end else null end`,
};

type FullIdentityRun = typeof heartbeatRuns.$inferSelect;
type IdentityRun = Pick<FullIdentityRun, keyof typeof runIdentityFields>;
type TaskIdentityRun = Pick<FullIdentityRun, keyof typeof runIdentityTaskFields>;
type BrokerIdentityRun = Pick<FullIdentityRun, keyof typeof runIdentityBrokerFields>;
type ProjectIdentityRun = Pick<FullIdentityRun, keyof typeof runIdentityProjectFields>;
export type RunIdentityReadScope = "github_credentials" | "request_authentication" | "identity" | "task_authorization" | "token_broker" | "project_execution";
export type RunIdentityCapture<Scope extends RunIdentityReadScope | undefined = undefined> = {
  run: Scope extends "identity" ? IdentityRun : Scope extends "task_authorization" ? TaskIdentityRun :
    Scope extends "token_broker" ? BrokerIdentityRun : Scope extends "project_execution" ? ProjectIdentityRun : FullIdentityRun;
  context: RunIdentityContext | null;
};

export const RUN_IDENTITY_RECONCILING_CODE = "run_identity_reconciling";
// Fork: a sender waits ten seconds for the acceptance, most take less than one. The call waits 7.5 s: the shortest client gives up after 10 s.
const DEFAULT_RUN_IDENTITY_RECONCILE_RETRY_DELAYS_MS = [50, 100, 200, 400, 800, 1000, 1000, 1000, 1000, 1000, 1000] as const;
/** Fork: the GitHub launcher asks again by itself after a 409, 29 times. */
const GITHUB_RECONCILE_RETRY_DELAYS_MS = [50, 100, 200, 400, 800] as const;

export function isRunIdentityReconcilingError(error: unknown): boolean {
  return error instanceof HttpError
    && error.status === 409
    && typeof error.details === "object"
    && error.details !== null
    && (error.details as { code?: unknown }).code === RUN_IDENTITY_RECONCILING_CODE;
}

export async function captureRunIdentity<Scope extends RunIdentityReadScope | undefined = undefined>(
  db: Db,
  input: { companyId: string; runId: string; agentId: string },
  options?: { readScope: Scope },
): Promise<RunIdentityCapture<Scope>> {
  return captureRunIdentityForPurpose(db, input, options);
}

/**
 * Retry boundedly when an in-flight steered message is still awaiting its
 * runner acknowledgement (`run_identity_reconciling` 409). Callers during a
 * live run use this so concurrent steering does not abort credential or tool
 * acquisition.
 */
export async function captureRunIdentityWithRetry<Scope extends RunIdentityReadScope | undefined = undefined>(
  db: Db,
  input: { companyId: string; runId: string; agentId: string },
  options?: { readScope?: Scope; retryDelaysMs?: readonly number[] },
): Promise<RunIdentityCapture<Scope>> {
  const retryDelaysMs = options?.retryDelaysMs ?? (options?.readScope === "github_credentials"
    ? GITHUB_RECONCILE_RETRY_DELAYS_MS : DEFAULT_RUN_IDENTITY_RECONCILE_RETRY_DELAYS_MS);
  const captureOptions = options?.readScope !== undefined ? { readScope: options.readScope } : undefined;
  for (let attempt = 0; ; attempt += 1) {
    try {
      const captured = await captureRunIdentity(db, input, captureOptions);
      // Fork: a Stop that came while the call waited holds for it as for any later call.
      if (attempt > 0) await assertAgentRunWriteAllowed(db, input.companyId, input);
      return captured;
    } catch (error) {
      if (!isRunIdentityReconcilingError(error)) throw error;
      if (attempt >= retryDelaysMs.length) {
        // Fork: the Runner's error stands in the journal. Where it proves that the message was not taken, the call is served.
        const { settleFailedAcceptance } = await import("./open-steering-acceptance.fork.js");
        if (attempt > retryDelaysMs.length || !await settleFailedAcceptance(db, input.runId).catch(() => false)) throw error;
        continue;
      }
      const delayMs = retryDelaysMs[attempt]!;
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }
}

export async function captureRunCompletionIdentity(
  db: Db,
  input: { companyId: string; runId: string; agentId: string; issueId: string },
): Promise<RunIdentityCapture<"github_credentials">> {
  return captureRunIdentityForPurpose(db, input, { readScope: "github_credentials" }, input.issueId);
}

/** Fork: the message is from the person the run already works for, so its acceptance changes nothing about whose credentials count. */
async function keepsPerson(tx: Pick<Db, "select">, run: Pick<FullIdentityRun, "id" | "activeIdentityContextId">, pending: RunIdentityContext) {
  if (!run.activeIdentityContextId) return false;
  const [active] = await tx.select({ person: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.id, run.activeIdentityContextId), eq(runIdentityContexts.runId, run.id),
      eq(runIdentityContexts.companyId, pending.companyId)));
  // A company default names a person who has not asked for anything. Their own message does.
  return active !== undefined && active.cause !== "company_default" && active.person === pending.responsibleUserId;
}

async function captureRunIdentityForPurpose<Scope extends RunIdentityReadScope | undefined = undefined>(
  db: Db,
  input: { companyId: string; runId: string; agentId: string },
  options?: { readScope: Scope },
  completionIssueId?: string,
): Promise<RunIdentityCapture<Scope>> {
  // Lock acquisition serializes with steering delivery and its durable acknowledgement.
  return db.transaction(async (tx) => {
    await lockIdentityTask(tx, input.companyId, input.runId);
    const [run] = await tx
      .select(options?.readScope === "identity" ? runIdentityFields :
        options?.readScope === "task_authorization" ? runIdentityTaskFields :
        options?.readScope === "token_broker" ? runIdentityBrokerFields :
        options?.readScope === "project_execution" ? runIdentityProjectFields :
        options?.readScope === "github_credentials" || options?.readScope === "request_authentication" ? {
        ...getTableColumns(heartbeatRuns),
        // PostgreSQL unpacks a saved context, which can be megabytes, for every use of its column. Joining an empty object
        // hands on one unpacked value; OFFSET 0 keeps the planner from putting the column back in its place.
        contextSnapshot: sql<Record<string, unknown> | null>`(select case when jsonb_typeof(unpacked.context) = 'object'
          then jsonb_build_object('issueId', unpacked.context->'issueId',
            'taskId', unpacked.context->'taskId', 'projectId', unpacked.context->'projectId',
            'executionPolicy', unpacked.context->'executionPolicy') else null end
          from (select ${heartbeatRuns.contextSnapshot} || '{}'::jsonb as context offset 0) unpacked)`,
        runnerProfileJson: sql<Record<string, unknown> | null>`null`,
        resultJson: sql<Record<string, unknown> | null>`null`,
        stdoutExcerpt: sql<string | null>`null`, stderrExcerpt: sql<string | null>`null`,
      } : getTableColumns(heartbeatRuns))
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, input.runId),
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.agentId, input.agentId),
          completionIssueId !== undefined ? eq(heartbeatRuns.nativeIssueId, completionIssueId) : undefined,
        ),
      )
      .for("no key update");
    if (!run || (run.status !== "running" && !(completionIssueId !== undefined && run.status === "succeeded")))
      throw forbidden(
        "Credential acquisition requires this agent's active run",
      );
    const [pending] = await tx
      .select()
      .from(runIdentityContexts)
      .where(
        and(
          eq(runIdentityContexts.runId, run.id),
          eq(runIdentityContexts.status, "pending"),
        ),
      )
      .limit(1);
    if (pending) {
      const acknowledgement = await storedSteeringAcknowledgement(tx, pending);
      if (acknowledgement) {
        await acceptSteeredIdentity(tx, pending);
        run.activeIdentityContextId = pending.id;
        run.responsibleUserId = pending.responsibleUserId;
      } else if (!preparesTakenOverRun(run.id) && !await keepsPerson(tx, run, pending)) {
        throw conflict(
          "Message acceptance is being reconciled; retry credential acquisition",
          { code: RUN_IDENTITY_RECONCILING_CODE },
        );
      }
    }
    const [context] = run.activeIdentityContextId
      ? await tx
          .select()
          .from(runIdentityContexts)
          .where(
            and(
              eq(runIdentityContexts.id, run.activeIdentityContextId),
              eq(runIdentityContexts.runId, run.id),
            ),
          )
      : [];
    return { run, context: context ?? null } as RunIdentityCapture<Scope>;
  });
}

export const requestRunIdentityFields = {
  nativeIssueId: heartbeatRuns.nativeIssueId,
  issueId: heartbeatRuns.issueId,
  taskContext: runTaskContextColumn,
  pendingIdentityContext: sql<boolean>`exists (select 1 from run_identity_contexts pending_context
    where pending_context.run_id = "heartbeat_runs"."id" and pending_context.status = 'pending')`,
  identityContext: sql<{ id: string; responsibleUserId: string | null } | null>`(select
    jsonb_build_object('id', active_context.id, 'responsibleUserId', active_context.responsible_user_id)
    from run_identity_contexts active_context
    where active_context.id = "heartbeat_runs"."active_identity_context_id"
      and active_context.run_id = "heartbeat_runs"."id")`,
};

type RequestRunIdentityRow = Pick<FullIdentityRun, "status" | "activeIdentityContextId" | "responsibleUserId"> & {
  nativeIssueId?: string | null;
  issueId?: string | null;
  taskContext?: Record<string, unknown> | null;
  pendingIdentityContext?: boolean | null;
  identityContext?: { id: string; responsibleUserId: string | null } | null;
};

export async function resolveRequestRunIdentity(
  db: Db,
  input: { companyId: string; runId: string; agentId: string },
  run: RequestRunIdentityRow,
): Promise<{ activeIdentityContextId: string | null; responsibleUserId: string | null }> {
  if (!run.activeIdentityContextId || run.status !== "running") {
    return { activeIdentityContextId: run.activeIdentityContextId, responsibleUserId: run.responsibleUserId };
  }
  if (run.pendingIdentityContext) {
    const captured = await captureRunIdentityWithRetry(db, input, { readScope: "request_authentication" });
    return { activeIdentityContextId: captured.context?.id ?? null, responsibleUserId: captured.context?.responsibleUserId ?? null };
  }
  assertRunTaskIdentity({ nativeIssueId: run.nativeIssueId, issueId: run.issueId, contextSnapshot: run.taskContext });
  return { activeIdentityContextId: run.identityContext?.id ?? null, responsibleUserId: run.identityContext?.responsibleUserId ?? null };
}

export async function listRunIdentityContexts(
  db: Db,
  companyId: string,
  runId: string,
) {
  return db
    .select()
    .from(runIdentityContexts)
    .where(
      and(
        eq(runIdentityContexts.companyId, companyId),
        eq(runIdentityContexts.runId, runId),
      ),
    )
    .orderBy(asc(runIdentityContexts.revision));
}

/** Late native acknowledgements settle reservations even when the HTTP caller timed out. */
export async function reconcileSteeredIdentity(
  db: Db,
  context: RunIdentityContext,
) {
  await db.transaction(async (tx) => {
    await lockIdentityTask(tx, context.companyId, context.runId);
    const [run] = await tx
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, context.runId),
          eq(heartbeatRuns.companyId, context.companyId),
        ),
      )
      .for("no key update");
    if (!run) return;
    await acceptSteeredIdentity(tx, context);
  });
}

/** Only events validated and persisted by the native control-plane transport count. */
export async function storedSteeringAcknowledgement(
  executor: Pick<Db, "select">,
  context: Pick<RunIdentityContext, "companyId" | "runId" | "messageId">,
  expectedTurnId?: string,
) {
  if (!context.messageId) return null;
  const [receipt] = await executor
    .select({ payload: heartbeatRunEvents.payload, seq: heartbeatRunEvents.seq, at: heartbeatRunEvents.createdAt })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, context.companyId),
        eq(heartbeatRunEvents.runId, context.runId),
        eq(heartbeatRunEvents.eventType, "item.completed"),
        sql`${heartbeatRunEvents.sourceEventId} is not null`,
        sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'steering_acknowledgement'`,
        sql`${heartbeatRunEvents.payload}->'prpEvent'->>'itemId' like ${`%:steer:${context.messageId}`}`,
        expectedTurnId ? sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${expectedTurnId}` : undefined,
      ),
    )
    .limit(1);
  const event = receipt?.payload?.prpEvent as { turnId?: string } | undefined;
  return typeof event?.turnId === "string" ? { turnId: event.turnId, afterEventSeq: receipt!.seq, at: receipt!.at } : null;
}
