import { and, eq, inArray, ne, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { assertAssigneesNotRetired } from "./hiring-manager.js";
import { recordTaskContentWithdrawn } from "./managed-ai-session-personal-use.js";
import {
  activityLog,
  channels,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import {
  applyKvLabelMutation,
  TaskAssignSchema,
  TaskCancelSchema,
  TaskHandoffSchema,
  TaskReopenSchema,
  type BoardEventView,
  type HeadlessIssueView,
  type IssueStatus,
} from "@paperclipai/shared";
import { HttpError, badRequest, conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { advanceTaskMonitors } from "./issue-monitor-wake-when.fork.js";
import type { heartbeatService } from "./heartbeat.js";
import { reviewPatchOnReopen } from "./issue-execution-policy.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { assertNoPersonMessageWaits } from "./person-message-waits.fork.js";
import { settingsForNewHolder } from "./main-agent-task-settings.fork.js";
import {
  ensureChannel,
  resolveAssigneeAgent,
  validateWritableKvLabelsOrThrow,
} from "./headless-channels.js";
import { dispatchManagedChannelPoolBestEffort } from "./headless-channel-admin.js";
import {
  appendBoardEvent,
  assertIssueChannelScopeAccess,
  enforceHeadlessScopes,
  loadHeadlessIssueView,
  publishCommittedBoardEvent,
  type DbOrTx,
  type HeadlessActorContext,
} from "./headless-common.js";
import { assertSchemaExists } from "./headless-schemas.js";
import { extractClaimToken, verifyClaimToken } from "./headless-task-queue.js";
import { assertNoAgentOpensStallHold, handOnStalledTask } from "./stalled-turn.fork.js";
import { handOverWaitingStarts } from "../modules/wake-queue/index.js"; // Fork
import { answerCustody } from "./question-response-delivery.js"; // Fork
import { holdStoppedAnswersAtHandOver } from "./fallen-card-answer.fork.js"; // Fork

function hasActiveWork(issue: {
  claimTokenHash: string | null;
  checkoutRunId: string | null;
  executionRunId: string | null;
}): boolean {
  return (
    issue.claimTokenHash !== null ||
    issue.checkoutRunId !== null ||
    issue.executionRunId !== null
  );
}

function activityActorFields(actor: HeadlessActorContext) {
  return {
    actorType: actor.principalType === "agent" ? ("agent" as const) : ("user" as const),
    actorId:
      actor.principalType === "agent"
        ? actor.agentId ?? "unknown-agent"
        : actor.userId ?? "board",
    agentId: actor.agentId ?? null,
    responsibleUserId: actor.responsibleUserId ?? null,
  };
}

function commentAuthorFields(actor: HeadlessActorContext) {
  return {
    authorType: actor.principalType === "agent" ? ("agent" as const) : ("user" as const),
    authorAgentId: actor.agentId ?? null,
    authorUserId: actor.agentId ? null : (actor.userId ?? null),
    actorProfile: actor.actorProfile ?? null,
  };
}

function assertNoReservedKeys(keys: string[]): void {
  for (const key of keys) {
    if (key.startsWith("paperclip.")) {
      throw badRequest("Label keys starting with 'paperclip.' are reserved", {
        error: "reserved_label",
        code: "reserved_label",
        key,
      });
    }
  }
}

export async function wakeAssignedAgent(
  heartbeat: ReturnType<typeof heartbeatService> | undefined,
  opts: {
    issueId: string;
    assigneeAgentId: string;
    reason: string;
    actor: HeadlessActorContext;
    channelPath?: string | null;
  },
): Promise<void> {
  if (!heartbeat) return;
  await heartbeat
    .wakeup(opts.assigneeAgentId, {
      source: "assignment",
      triggerDetail: "system",
      reason: opts.reason,
      payload: {
        issueId: opts.issueId,
        ...(opts.channelPath ? { channelPath: opts.channelPath } : {}),
      },
      idempotencyKey: `assign:${opts.issueId}:${opts.assigneeAgentId}:${Date.now()}`,
      requestedByActorType: opts.actor.principalType === "agent" ? "agent" : "user",
      requestedByActorId:
        opts.actor.principalType === "agent"
          ? opts.actor.agentId ?? "unknown-agent"
          : opts.actor.userId ?? "board",
      contextSnapshot: {
        issueId: opts.issueId,
        taskId: opts.issueId,
        wakeReason: opts.reason,
      },
    })
    .catch(() => {
      // Best-effort wakeup; assignment is already durably committed
    });
}

export async function assignTask(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  opts?: {
    heartbeat?: ReturnType<typeof heartbeatService>;
    authorizeTargetAssignee?: (tx: DbOrTx, targetAgentId: string | null) => Promise<void>;
    /** Fork: the agent's run that asks. */
    actorRunId?: string | null;
  },
): Promise<HeadlessIssueView> {
  enforceHeadlessScopes(actor, { action: "tasks.assign" });
  const parsed = TaskAssignSchema.safeParse(rawInput ?? {});
  if (!parsed.success) {
    throw badRequest(
      parsed.error.issues
        .map((i) => `${i.path.join(".") || "$"}: ${i.message}`)
        .join("; "),
    );
  }
  const input = parsed.data;

  const wantsUnassign =
    input.unassign === true ||
    input.assignee === null ||
    input.assigneeAgentId === null;
  if (!wantsUnassign && !input.assignee && !input.assigneeAgentId) {
    throw badRequest("Provide 'assignee', 'assigneeAgentId', or 'unassign: true'");
  }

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
    await assertNoAgentOpensStallHold(tx, actor.agentId, issue);

    const { channel: targetChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    if (hasActiveWork(issue) && !input.force) {
      throw conflict(
        "Task currently has an active lease or execution run; pass --force to fence the active worker and reassign",
        {
          code: "task_claimed",
          claimEpoch: Number(issue.claimEpoch ?? 0),
          next: [`pc tasks assign ${issue.identifier ?? issue.id} --force`],
        },
      );
    }

    const resolvedAgentId = wantsUnassign
      ? null
      : await resolveAssigneeAgent(tx, issue.companyId, {
          ...(input.assigneeAgentId ? { assigneeAgentId: input.assigneeAgentId } : {}),
          ...(input.assignee ? { for: input.assignee } : {}),
        });

    if (opts?.authorizeTargetAssignee) {
      await opts.authorizeTargetAssignee(tx, resolvedAgentId);
    }
    const now = new Date();
    const clearingLease = hasActiveWork(issue);
    const shouldPromoteBacklog =
      resolvedAgentId !== null && issue.status === "backlog" && !input.keepStatus;
    const shouldReturnLeasedToTodo =
      clearingLease && issue.status === "in_progress";
    const nextStatus: IssueStatus = shouldPromoteBacklog || shouldReturnLeasedToTodo
      ? "todo"
      : (issue.status as IssueStatus);
    // Fork: the task is locked here. "force" overrules another run, not a person who waits. The status counts too: it can change without a new agent.
    if (actor.principalType === "agent") await assertNoPersonMessageWaits(tx as unknown as Db, issue, { assigneeAgentId: resolvedAgentId, status: nextStatus }, opts?.actorRunId ?? null);

    // Fork: a task that a stall holds changes hands as on the page. Its status stays until the new agent starts.
    const handedOn = resolvedAgentId !== issue.assigneeAgentId
      && await handOnStalledTask(db, tx, issue, { agentId: resolvedAgentId, movedOn: false, actorUserId: actor.userId });

    if (clearingLease) {
      if (issue.executionRunId && issue.monitorNextCheckAt) await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, issue.id);
    }
    if (resolvedAgentId === null && nextStatus === "todo" && issue.channelId) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.managedChannelPools, issue.channelId);
    }

    const [updated] = await tx
      .update(issues)
      .set({
        assigneeAgentId: resolvedAgentId,
        assigneeUserId: null,
        ...(await settingsForNewHolder(tx, { task: issue, agentId: resolvedAgentId, actor })),
        status: nextStatus,
        ...(clearingLease
          ? {
              claimEpoch: Number(issue.claimEpoch ?? 0) + 1,
              claimTokenHash: null,
              claimLeasedAt: null,
              claimLeaseExpiresAt: null,
              claimHolderAgentId: null,
              claimHolderUserId: null,
              claimHolderProfile: null,
              checkoutRunId: null,
              executionRunId: null,
            }
          : {}),
        updatedAt: now,
      })
      .where(eq(issues.id, issue.id))
      .returning();
    // A hiring manager's retirement of the new assignee cannot interleave (see the helper).
    if (resolvedAgentId && resolvedAgentId !== issue.assigneeAgentId) await assertAssigneesNotRetired(tx, issue.companyId, [resolvedAgentId]);
    // Fork: this route writes the task itself, so it also passes on what a person wrote before the former agent's turn began.
    // An answer that a Stop holds goes along as held, first, as on the page's route (issues.ts). It starts nothing by itself.
    if (resolvedAgentId !== issue.assigneeAgentId) {
      await holdStoppedAnswersAtHandOver(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId });
      await answerCustody.reproject(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id }, resolvedAgentId);
      await handOverWaitingStarts(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
        fromAgentId: issue.assigneeAgentId, toAgentId: nextStatus === "done" || nextStatus === "cancelled" ? null : resolvedAgentId });
    }

    if (input.comment?.trim()) {
      await tx.insert(issueComments).values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.comment.trim(),
        ...commentAuthorFields(actor),
      });
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      ...activityActorFields(actor),
      action: resolvedAgentId ? "issue.assigned" : "issue.unassigned",
      entityType: "issue",
      entityId: updated!.id,
      details: {
        assigneeAgentId: resolvedAgentId,
        status: nextStatus,
        forcedLeaseClear: clearingLease,
      },
    });

    const events: BoardEventView[] = [];
    const assignEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.assigned",
      channelId: updated!.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: updated!.id,
      identifier: updated!.identifier ?? updated!.id,
      actor,
      payload: {
        assigneeAgentId: resolvedAgentId,
        status: nextStatus,
        kvLabels: updated!.kvLabels ?? {},
      },
    });
    events.push(assignEvent);

    if (resolvedAgentId === null && nextStatus === "todo") {
      const readyEvent = await appendBoardEvent(tx, {
        companyId: issue.companyId,
        type: "task.ready",
        channelId: updated!.channelId,
        channelPath: targetChannel?.path ?? null,
        issueId: updated!.id,
        identifier: updated!.identifier ?? updated!.id,
        actor,
        payload: {
          kvLabels: updated!.kvLabels ?? {},
        },
      });
      events.push(readyEvent);
    }

    const view = await loadHeadlessIssueView(
      tx,
      updated!.id,
      events[events.length - 1]!.cursor,
    );

    return {
      view,
      events,
      resolvedAgentId,
      nextStatus,
      handedOn,
      channelId: updated!.channelId,
      channelPath: targetChannel?.path ?? null,
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }

  if (
    committed.resolvedAgentId &&
    (committed.nextStatus === "todo" || committed.nextStatus === "in_progress" || (committed.handedOn && committed.nextStatus === "blocked"))
  ) {
    await wakeAssignedAgent(opts?.heartbeat, {
      issueId: committed.view.id,
      assigneeAgentId: committed.resolvedAgentId,
      reason: "issue_assigned",
      actor,
      channelPath: committed.channelPath,
    });
  } else if (
    committed.resolvedAgentId === null &&
    committed.nextStatus === "todo" &&
    committed.channelId
  ) {
    await dispatchManagedChannelPoolBestEffort(db, actor.companyId, committed.channelId, {
      heartbeat: opts?.heartbeat,
      actor,
    });
  }

  return committed.view;
}

export async function handoffTask(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  headerToken?: string,
  opts?: {
    heartbeat?: ReturnType<typeof heartbeatService>;
    authorizeTargetAssignee?: (tx: DbOrTx, targetAgentId: string | null) => Promise<void>;
    /** Fork: the agent's run that asks. */
    actorRunId?: string | null;
  },
): Promise<HeadlessIssueView> {
  enforceHeadlessScopes(actor, { action: "tasks.handoff" });
  const parsed = TaskHandoffSchema.safeParse(rawInput ?? {});
  if (!parsed.success) {
    throw badRequest(
      parsed.error.issues
        .map((i) => `${i.path.join(".") || "$"}: ${i.message}`)
        .join("; "),
    );
  }
  const input = parsed.data;
  const token = extractClaimToken(input.claimToken, headerToken);

  if (input.labels) {
    validateWritableKvLabelsOrThrow(input.labels);
  }
  if (input.unsetLabels) {
    assertNoReservedKeys(input.unsetLabels);
  }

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
    await assertNoAgentOpensStallHold(tx, actor.agentId, issue);

    const { channel: sourceChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    if (issue.status === "done" || issue.status === "cancelled") {
      throw conflict("Cannot hand off a completed or cancelled task; reopen it first", {
        code: "task_finished",
        status: issue.status,
      });
    }

    // Fence active lease if one exists
    const epochMatches =
      input.claimEpoch === undefined || Number(issue.claimEpoch ?? 0) === input.claimEpoch;
    const hadActiveLease = issue.claimTokenHash !== null;
    if (hadActiveLease) {
      if (
        issue.status !== "in_progress" ||
        !verifyClaimToken(issue.claimTokenHash, token) ||
        !epochMatches
      ) {
        throw conflict("claim_lost", {
          code: "claim_lost",
          currentEpoch: Number(issue.claimEpoch ?? 0),
          status: issue.status,
        });
      }
    } else if (issue.checkoutRunId !== null || issue.executionRunId !== null) {
      throw conflict("Task currently has an active execution run", {
        code: "task_claimed",
        status: issue.status,
      });
    } else if (token !== undefined || !epochMatches) {
      throw conflict("claim_lost", {
        code: "claim_lost",
        currentEpoch: Number(issue.claimEpoch ?? 0),
        status: issue.status,
      });
    }

    let finalChannel = sourceChannel;
    if (input.channel !== undefined) {
      finalChannel = await ensureChannel(tx, issue.companyId, actor, {
        path: input.channel,
      });
    }

    let nextKvLabels = (issue.kvLabels ?? {}) as Record<string, string>;
    let labelsChanged = false;
    if (
      input.labels !== undefined ||
      (input.unsetLabels && input.unsetLabels.length > 0) ||
      input.ifLabels !== undefined
    ) {
      const applied = applyKvLabelMutation(nextKvLabels, {
        ...(input.labels ? { set: input.labels } : {}),
        ...(input.unsetLabels ? { unset: input.unsetLabels } : {}),
        ...(input.ifLabels ? { if: input.ifLabels } : {}),
      });
      if (!applied.ok) {
        throw conflict("label_conflict", {
          code: "label_conflict",
          conflictingKeys: applied.conflictingKeys,
        });
      }
      nextKvLabels = applied.labels;
      labelsChanged = true;
    }

    let nextAssigneeAgentId = issue.assigneeAgentId;
    let nextAssigneeUserId = issue.assigneeUserId;
    let assigneeChanging = false;
    if (input.unassign || input.assignee === null) {
      nextAssigneeAgentId = null;
      nextAssigneeUserId = null;
      assigneeChanging = true;
    } else if (input.assignee !== undefined) {
      nextAssigneeAgentId = await resolveAssigneeAgent(tx, issue.companyId, {
        for: input.assignee,
      });
      nextAssigneeUserId = null;
      assigneeChanging = true;
    }
    if (assigneeChanging && opts?.authorizeTargetAssignee) {
      await opts.authorizeTargetAssignee(tx, nextAssigneeAgentId);
    }
    // Fork: the task is locked here. Whoever has claimed the task is at work on it. The status is set below, also when the agent stays.
    if (actor.principalType === "agent" && !hadActiveLease) await assertNoPersonMessageWaits(tx as unknown as Db, issue, { assigneeAgentId: nextAssigneeAgentId, status: input.status ?? "todo" }, opts?.actorRunId ?? null);

    let nextResultSchemaRef = issue.resultSchemaRef;
    if (input.resultSchema !== undefined) {
      if (input.resultSchema === null) {
        nextResultSchemaRef = null;
      } else {
        const verified = await assertSchemaExists(
          tx as unknown as Db,
          issue.companyId,
          input.resultSchema,
        );
        nextResultSchemaRef = verified;
      }
    }

    const nextStatus: IssueStatus = input.status ?? "todo";
    const now = new Date();
    // Fork: a task that a stall holds changes hands as on the page.
    const handedOn = await handOnStalledTask(db, tx, issue, { agentId: nextAssigneeAgentId, movedOn: nextStatus === "todo", actorUserId: actor.userId });
    if (hadActiveLease) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, issue.id);
    }
    if (issue.channelId) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.managedChannelPools, issue.channelId);
    }
    if (
      nextStatus === "todo" &&
      nextAssigneeAgentId === null &&
      nextAssigneeUserId === null &&
      (finalChannel?.id ?? issue.channelId)
    ) {
      await notifyDeliveryWork(
        tx,
        DELIVERY_QUEUES.managedChannelPools,
        (finalChannel?.id ?? issue.channelId)!,
      );
    }

    const nextEpoch = hadActiveLease
      ? Number(issue.claimEpoch ?? 0) + 1
      : Number(issue.claimEpoch ?? 0);

    const [updated] = await tx
      .update(issues)
      .set({
        status: nextStatus,
        ...(handedOn ? { unblockDescriptor: null, blockedTransitionAt: null, blockedOwnerNotifiedAt: null } : {}),
        channelId: finalChannel ? finalChannel.id : issue.channelId,
        ...(labelsChanged ? { kvLabels: nextKvLabels } : {}),
        assigneeAgentId: nextAssigneeAgentId,
        assigneeUserId: nextAssigneeUserId,
        ...(await settingsForNewHolder(tx, { task: issue, agentId: nextAssigneeAgentId, actor })),
        ...(input.priority !== undefined ? { priority: input.priority } : {}),
        resultSchemaRef: nextResultSchemaRef,
        ...(hadActiveLease
          ? {
              claimEpoch: nextEpoch,
              claimTokenHash: null,
              claimLeasedAt: null,
              claimLeaseExpiresAt: null,
              claimHolderAgentId: null,
              claimHolderUserId: null,
              claimHolderProfile: null,
              claimAttemptCount: Math.max(0, (issue.claimAttemptCount ?? 0) - 1),
            }
          : {}),
        updatedAt: now,
      })
      .where(eq(issues.id, issue.id))
      .returning();
    // A hiring manager's retirement of the new assignee cannot interleave (see the helper).
    if (assigneeChanging && nextAssigneeAgentId && nextAssigneeAgentId !== issue.assigneeAgentId) {
      await assertAssigneesNotRetired(tx, issue.companyId, [nextAssigneeAgentId]);
    }
    if (nextAssigneeAgentId !== issue.assigneeAgentId) { // Fork: as assignTask; a task handed off is always open
      await holdStoppedAnswersAtHandOver(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId });
      await answerCustody.reproject(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id }, nextAssigneeAgentId);
      await handOverWaitingStarts(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
        fromAgentId: issue.assigneeAgentId, toAgentId: nextAssigneeAgentId });
    }

    if (finalChannel && finalChannel.id !== issue.channelId) {
      if (issue.channelId) await recordTaskContentWithdrawn(tx, { companyId: issue.companyId, issueIds: [issue.id] });
      await tx
        .update(channels)
        .set({ lastActivityAt: now, updatedAt: now })
        .where(eq(channels.id, finalChannel.id));
    }

    if (input.comment?.trim()) {
      await tx.insert(issueComments).values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.comment.trim(),
        ...commentAuthorFields(actor),
      });
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      ...activityActorFields(actor),
      action: "issue.handed_off",
      entityType: "issue",
      entityId: updated!.id,
      details: {
        fromChannel: sourceChannel?.path ?? null,
        toChannel: finalChannel?.path ?? null,
        status: nextStatus,
        assigneeAgentId: nextAssigneeAgentId,
      },
    });

    const events: BoardEventView[] = [];
    const handoffEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.handed_off",
      channelId: updated!.channelId,
      channelPath: finalChannel?.path ?? null,
      issueId: updated!.id,
      identifier: updated!.identifier ?? updated!.id,
      actor,
      payload: {
        fromChannel: sourceChannel?.path ?? null,
        toChannel: finalChannel?.path ?? null,
        status: nextStatus,
        assigneeAgentId: nextAssigneeAgentId,
        kvLabels: updated!.kvLabels ?? {},
      },
    });
    events.push(handoffEvent);

    if (nextStatus === "todo" && nextAssigneeAgentId === null && nextAssigneeUserId === null) {
      const readyEvent = await appendBoardEvent(tx, {
        companyId: issue.companyId,
        type: "task.ready",
        channelId: updated!.channelId,
        channelPath: finalChannel?.path ?? null,
        issueId: updated!.id,
        identifier: updated!.identifier ?? updated!.id,
        actor,
        payload: {
          kvLabels: updated!.kvLabels ?? {},
        },
      });
      events.push(readyEvent);
    }

    const view = await loadHeadlessIssueView(
      tx,
      updated!.id,
      events[events.length - 1]!.cursor,
    );

    return {
      view,
      events,
      nextAssigneeAgentId,
      nextStatus,
      channelId: updated!.channelId,
      channelPath: finalChannel?.path ?? null,
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }

  if (committed.nextAssigneeAgentId && committed.nextStatus === "todo") {
    await wakeAssignedAgent(opts?.heartbeat, {
      issueId: committed.view.id,
      assigneeAgentId: committed.nextAssigneeAgentId,
      reason: "issue_handed_off",
      actor,
      channelPath: committed.channelPath,
    });
  } else if (
    committed.nextAssigneeAgentId === null &&
    committed.nextStatus === "todo" &&
    committed.channelId
  ) {
    await dispatchManagedChannelPoolBestEffort(db, actor.companyId, committed.channelId, {
      heartbeat: opts?.heartbeat,
      actor,
    });
  }

  return committed.view;
}

/** Stops a run that a task cancel unbound, the same way the issue route's cancel does: it records an agent
 * canceller on the run, then cancels it with `issue_cancelled`. The task is already committed as cancelled, so a
 * failed stop is logged and recorded, never thrown. A native stop that is still pending counts as requested. */
async function cancelUnboundRun(db: Db, heartbeat: ReturnType<typeof heartbeatService> | undefined, issueId: string,
  runId: string, actor: HeadlessActorContext): Promise<void> {
  if (!heartbeat) return;
  const fields = activityActorFields(actor);
  const record = (action: string, agentId?: string) => db.insert(activityLog).values({ companyId: actor.companyId, ...fields, action,
    entityType: "heartbeat_run", entityId: runId, details: { ...(agentId ? { agentId } : {}), source: "task_api_cancel", issueId } })
    .then(() => undefined, err => logger.warn({ err, issueId, runId, action }, "failed to record the task cancel's run stop"));
  let run: Awaited<ReturnType<typeof heartbeat.getRun>>;
  try {
    run = await heartbeat.getRun(runId);
  } catch (err) {
    // Without the run its task is unknown, so nothing is stopped. It may still be working: say so.
    logger.warn({ err, issueId, runId }, "failed to read the run of a cancelled task; it may still be running");
    await record("heartbeat.cancel_failed");
    return;
  }
  if (!run || !["queued", "running"].includes(run.status)) return;
  // The task's binding names the run that checked it out, which may be working another task (a parent's run
  // that checked out its child). Only a run working this task stops with it.
  const context = run.contextSnapshot as Record<string, unknown> | null;
  const runTaskId = run.nativeIssueId ?? run.issueId ?? (typeof context?.issueId === "string" ? context.issueId : null);
  if (runTaskId !== issueId) return;
  // The first canceller stays. A native run gets its canceller with the Stop itself, under the run lock.
  const cancellingAgentId = actor.principalType === "agent" ? actor.agentId : null;
  if (cancellingAgentId) {
    await db.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        cancelledByActorType: "agent", cancelledByAgentId: cancellingAgentId,
      })}::jsonb`,
    }).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, run.companyId), ne(heartbeatRuns.runtimeMode, "native"),
      inArray(heartbeatRuns.status, ["queued", "running"]),
      sql`${heartbeatRuns.resultJson}->>'cancelledByActorType' is null`))
      .catch(err => logger.warn({ err, issueId, runId }, "failed to record the agent that cancelled the task's run"));
  }
  try {
    const stopped = await heartbeat.cancelRun(runId, "Cancelled because the issue was set to cancelled", {
      errorCode: "issue_cancelled",
      eventMessage: "run cancelled because the issue was set to cancelled",
      eventPayload: { issueId },
      keepAcceptedAnswer: true,
      ...(cancellingAgentId ? { cancelledByAgentId: cancellingAgentId } : {}),
    });
    // A run that finished before the stop, or only still saves its workspace, was not cancelled.
    if (stopped?.status !== "cancelled") return;
    await record("heartbeat.cancelled", run.agentId);
  } catch (err) {
    // The durable Stop intent is committed; only its remote owner's acknowledgement is outstanding.
    if (err instanceof HttpError && (err.details as { code?: unknown } | undefined)?.code === "native_stop_pending") {
      await record("heartbeat.cancelled", run.agentId);
      return;
    }
    logger.warn({ err, issueId, runId }, "failed to cancel run for cancelled task");
    await record("heartbeat.cancel_failed", run.agentId);
  }
}

export async function cancelTask(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  headerToken?: string,
  opts?: { heartbeat?: ReturnType<typeof heartbeatService> },
  /** Fork: the agent's run that asks. */
  actorRunId?: string | null,
): Promise<HeadlessIssueView> {
  enforceHeadlessScopes(actor, { action: "tasks.cancel" });
  const parsed = TaskCancelSchema.safeParse(rawInput ?? {});
  if (!parsed.success) {
    throw badRequest(
      parsed.error.issues
        .map((i) => `${i.path.join(".") || "$"}: ${i.message}`)
        .join("; "),
    );
  }
  const input = parsed.data;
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

    if (issue.conversationAgentId !== null) {
      throw unprocessable("Stop the active reply instead of cancelling the persistent conversation");
    }

    const hadActiveLease = issue.claimTokenHash !== null;
    const hadActiveRun = issue.checkoutRunId !== null || issue.executionRunId !== null;
    const epochMatches =
      input.claimEpoch === undefined || Number(issue.claimEpoch ?? 0) === input.claimEpoch;
    if (!input.force) {
      if (hadActiveLease) {
        if (!verifyClaimToken(issue.claimTokenHash, token) || !epochMatches) {
          throw conflict(
            "Task has an active lease held by another worker; pass --force to cancel anyway",
            {
              code: "task_claimed",
              currentEpoch: Number(issue.claimEpoch ?? 0),
            },
          );
        }
      } else if (hadActiveRun) {
        throw conflict(
          "Task has an active execution run; pass --force to cancel anyway",
          {
            code: "task_claimed",
            status: issue.status,
          },
        );
      } else if (token !== undefined || !epochMatches) {
        throw conflict("claim_lost", {
          code: "claim_lost",
          currentEpoch: Number(issue.claimEpoch ?? 0),
          status: issue.status,
        });
      }
    }

    // Fork: the task is locked here. "force" overrules another run, not a person who waits. Whoever has claimed the task is at work on it.
    const holdsClaim = hadActiveLease && epochMatches && verifyClaimToken(issue.claimTokenHash, token);
    if (actor.principalType === "agent" && !holdsClaim) await assertNoPersonMessageWaits(tx as unknown as Db, issue, { status: "cancelled" }, actorRunId ?? null);

    const now = new Date();
    const clearingActiveWork = hadActiveLease || hadActiveRun;
    if (clearingActiveWork) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.claimLeaseExpiry, issue.id);
    }
    if (issue.channelId) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.managedChannelPools, issue.channelId);
    }

    const [updated] = await tx
      .update(issues)
      .set({
        status: "cancelled",
        cancelledAt: now,
        ...(clearingActiveWork
          ? {
              claimEpoch: Number(issue.claimEpoch ?? 0) + 1,
              claimTokenHash: null,
              claimLeasedAt: null,
              claimLeaseExpiresAt: null,
              claimHolderAgentId: null,
              claimHolderUserId: null,
              claimHolderProfile: null,
              checkoutRunId: null,
              executionRunId: null,
              executionAgentNameKey: null,
              executionLockedAt: null,
            }
          : {}),
        updatedAt: now,
      })
      .where(eq(issues.id, issue.id))
      .returning();

    await advanceTaskMonitors(tx, updated!);
    if (input.reason?.trim()) {
      await tx.insert(issueComments).values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.reason.trim(),
        ...commentAuthorFields(actor),
      });
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      ...activityActorFields(actor),
      action: "issue.cancelled",
      entityType: "issue",
      entityId: updated!.id,
      details: {
        ...(input.reason?.trim() ? { reason: input.reason.trim() } : {}),
      },
    });

    const event = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.cancelled",
      channelId: updated!.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: updated!.id,
      identifier: updated!.identifier ?? updated!.id,
      actor,
      payload: {
        ...(input.reason?.trim() ? { reason: input.reason.trim() } : {}),
        kvLabels: updated!.kvLabels ?? {},
      },
    });

    const view = await loadHeadlessIssueView(tx, updated!.id, event.cursor);
    const unboundRunIds = clearingActiveWork
      ? [...new Set([issue.executionRunId, issue.checkoutRunId].filter((id): id is string => Boolean(id)))]
      : [];
    return { view, event, unboundRunIds };
  });

  publishCommittedBoardEvent(committed.event);
  // A cancelled task's live run stops with it, as when the task is set to cancelled through the issue route.
  // Dropping the binding alone left the run working on a cancelled task until it finished.
  for (const runId of committed.unboundRunIds) await cancelUnboundRun(db, opts?.heartbeat, issueId, runId, actor);
  return committed.view;
}

export async function reopenTask(
  db: Db,
  issueId: string,
  actor: HeadlessActorContext,
  rawInput: unknown,
  opts?: {
    heartbeat?: ReturnType<typeof heartbeatService>;
    /** Fork: the agent's run that asks. */
    actorRunId?: string | null;
  },
): Promise<HeadlessIssueView> {
  enforceHeadlessScopes(actor, { action: "tasks.reopen" });
  const parsed = TaskReopenSchema.safeParse(rawInput ?? {});
  if (!parsed.success) {
    throw badRequest(
      parsed.error.issues
        .map((i) => `${i.path.join(".") || "$"}: ${i.message}`)
        .join("; "),
    );
  }
  const input = parsed.data;
  const targetStatus = input.status ?? "todo";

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
    await assertNoAgentOpensStallHold(tx, actor.agentId, issue);

    const { channel: targetChannel } = await assertIssueChannelScopeAccess(
      tx,
      issue,
      actor,
    );

    const isTerminal = issue.status === "done" || issue.status === "cancelled";
    if (issue.claimTokenHash !== null || (!isTerminal && hasActiveWork(issue))) {
      throw conflict("Cannot reopen a task that currently holds an active lease or run", {
        code: "task_claimed",
        status: issue.status,
      });
    }

    if (actor.principalType === "agent") {
      if (issue.status === "cancelled") {
        throw forbidden(
          "Cancelled tasks require explicit human or board restore authority to reopen",
          { code: "restore_authority_required", status: issue.status },
        );
      }
      const trust = issue.sourceTrust as { level?: string; disposition?: string } | null;
      if (trust?.level === "untrusted" || trust?.disposition === "quarantined") {
        throw forbidden(
          "Agents cannot reopen untrusted or quarantined tasks",
          { code: "untrusted_source_reopen_denied" },
        );
      }
    }

    const activePauseHold = await issueTreeControlService(db).getActivePauseHoldGate(
      actor.companyId,
      issue.id,
    );
    if (activePauseHold) {
      throw conflict("Issue tree is currently paused", {
        code: "issue_paused",
        holdId: activePauseHold.holdId,
        rootIssueId: activePauseHold.rootIssueId,
      });
    }

    // Fork: the task is locked here. This way isn't for closed tasks alone: it sets an open one back too.
    if (actor.principalType === "agent") await assertNoPersonMessageWaits(tx as unknown as Db, issue, { status: targetStatus }, opts?.actorRunId ?? null);

    const blockerRows = await tx.execute<{ cnt: number }>(sql`
      SELECT count(*)::int AS cnt
      FROM issue_relations ir
      INNER JOIN issues bi ON bi.id = ir.issue_id
      WHERE ir.company_id = ${issue.companyId}
        AND ir.related_issue_id = ${issue.id}
        AND ir.type = 'blocks'
        AND bi.status <> 'done'
    `);
    const hasOpenBlockers = Number(blockerRows[0]?.cnt ?? 0) > 0;

    const now = new Date();
    // Fork: a task that a stall holds gets going as with To do on the page.
    const movedOn = targetStatus === "todo"
      && await handOnStalledTask(db, tx, issue, { agentId: issue.assigneeAgentId, movedOn: true, actorUserId: actor.userId });
    if (
      targetStatus === "todo" &&
      !hasOpenBlockers &&
      !issue.assigneeAgentId &&
      !issue.assigneeUserId &&
      issue.channelId
    ) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.managedChannelPools, issue.channelId);
    }
    const [updated] = await tx
      .update(issues)
      .set({
        status: targetStatus,
        ...(movedOn ? { unblockDescriptor: null, blockedTransitionAt: null, blockedOwnerNotifiedAt: null } : {}),
        ...reviewPatchOnReopen(issue, targetStatus),
        completedAt: null,
        cancelledAt: null,
        checkoutRunId: null,
        executionRunId: null,
        updatedAt: now,
      })
      .where(eq(issues.id, issue.id))
      .returning();

    if (input.comment?.trim()) {
      await tx.insert(issueComments).values({
        companyId: issue.companyId,
        issueId: issue.id,
        body: input.comment.trim(),
        ...commentAuthorFields(actor),
      });
    }

    await tx.insert(activityLog).values({
      companyId: issue.companyId,
      ...activityActorFields(actor),
      action: "issue.reopened",
      entityType: "issue",
      entityId: updated!.id,
      details: {
        previousStatus: issue.status,
        status: targetStatus,
      },
    });

    const events: BoardEventView[] = [];
    const reopenEvent = await appendBoardEvent(tx, {
      companyId: issue.companyId,
      type: "task.reopened",
      channelId: updated!.channelId,
      channelPath: targetChannel?.path ?? null,
      issueId: updated!.id,
      identifier: updated!.identifier ?? updated!.id,
      actor,
      payload: {
        previousStatus: issue.status,
        status: targetStatus,
        kvLabels: updated!.kvLabels ?? {},
      },
    });
    events.push(reopenEvent);

    if (
      targetStatus === "todo" &&
      !hasOpenBlockers &&
      !updated!.assigneeAgentId &&
      !updated!.assigneeUserId
    ) {
      const readyEvent = await appendBoardEvent(tx, {
        companyId: issue.companyId,
        type: "task.ready",
        channelId: updated!.channelId,
        channelPath: targetChannel?.path ?? null,
        issueId: updated!.id,
        identifier: updated!.identifier ?? updated!.id,
        actor,
        payload: {
          kvLabels: updated!.kvLabels ?? {},
        },
      });
      events.push(readyEvent);
    }

    const view = await loadHeadlessIssueView(
      tx,
      updated!.id,
      events[events.length - 1]!.cursor,
    );
    return {
      view,
      events,
      channelId: updated!.channelId,
      assigneeAgentId: updated!.assigneeAgentId,
      channelPath: targetChannel?.path ?? null,
      hasOpenBlockers,
    };
  });

  for (const ev of committed.events) {
    publishCommittedBoardEvent(ev);
  }

  if (targetStatus === "todo" && !committed.hasOpenBlockers) {
    if (committed.assigneeAgentId) {
      await wakeAssignedAgent(opts?.heartbeat, {
        issueId: committed.view.id,
        assigneeAgentId: committed.assigneeAgentId,
        reason: "issue_reopened",
        actor,
        channelPath: committed.channelPath,
      });
    } else if (committed.channelId) {
      await dispatchManagedChannelPoolBestEffort(db, actor.companyId, committed.channelId, {
        heartbeat: opts?.heartbeat,
        actor,
      });
    }
  }

  return committed.view;
}
