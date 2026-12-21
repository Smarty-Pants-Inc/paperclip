import { Router, type Request } from "express";
import { and, eq } from "drizzle-orm";
import { activityLog, approvals, budgetIncidents, heartbeatRuns, issueApprovals, type Db } from "@paperclipai/db";
import {
  addApprovalCommentSchema,
  cancelApprovalSchema,
  createApprovalSchema,
  requestApprovalRevisionSchema,
  resolveApprovalSchema,
  resubmitApprovalSchema,
} from "@paperclipai/shared";
import { conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { evaluateOwnerPrimaryAgentAnswer } from "../services/owner-primary-agent-answers.js";
import { resolvableApprovalStatuses, type ApprovalResolutionHooks } from "../lib/approval-records.js";
import { attentionAlreadyClosedError } from "../services/attention-already-closed.js";
import { attentionHandledDetails, attentionHandledFor, ownerPrimaryAgentHandledFor, resolveAttentionCardAudience, type AttentionHandledFor } from "../services/attention-receipts.js";
import { loadCompanyAttentionConfig } from "../services/attention.js";
import { logActivityAfterCommit } from "../services/activity-log.js";
import { validate } from "../middleware/validate.js";
import { logger } from "../middleware/logger.js";
import {
  approvalService,
  accessService,
  heartbeatService,
  issueApprovalService,
  logActivity,
} from "../services/index.js";
import { assertBoard, assertCompanyAccess, getAccessibleResource, getActorInfo, hasCompanyAccess } from "./authz.js";
import { assertMayResolveApproval, assertMayWriteConversation, gatedIssueByReference, primaryAgentRuleAlwaysAllows } from "./primary-agent-gates.js";
import { redactEventPayload } from "../redaction.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { issueService } from "../services/issues.js";
import { approvalReadSqlCondition, canActorReadApproval } from "../services/authorization.js";
import { REVIEW_PATH_RECOVERY_INSTRUCTION } from "../services/recovery/review-path-recovery.js";
import { agentPermissionGrantActor } from "../services/agent-grant-actor.js";
// Fork: an agent granted approvals:decide by a person decides approvals as that person (agentPermissionGrantActor), never its own request.

function redactApprovalPayload<T extends { payload: Record<string, unknown> }>(approval: T): T {
  return {
    ...approval,
    payload: redactEventPayload(approval.payload) ?? {},
  };
}

function isStatusOnlyRecoveryContext(contextSnapshot: unknown) {
  if (!contextSnapshot || typeof contextSnapshot !== "object" || Array.isArray(contextSnapshot)) return false;
  const context = contextSnapshot as Record<string, unknown>;
  return context.recoveryIntent === "status_only" &&
    context.allowDeliverableWork === false &&
    context.allowDocumentUpdates === false &&
    context.resumeRequiresNormalModel === true;
}

/**
 * Review-path wakes after an approval leaves `pending`: a linked task in review
 * may have no other waiting path left, so its assignee is woken to choose one.
 * Approve, reject and cancel share these.
 */
/**
 * Who decided: a person, or a person's own primary agent deciding for them. The activity rows and wakes name the agent
 * then, never the user "board".
 */
type ApprovalDecisionActor =
  | { actorType: "user"; actorId: string }
  | { actorType: "agent"; actorId: string; agentId: string; runId: string; forUserId: string };

/** "For P" on every follow-on record of a decision a person's own primary agent made for them. */
function decisionForDetails(actor: ApprovalDecisionActor) {
  return actor.actorType === "agent" ? { answeredForUserId: actor.forUserId } : {};
}

function decisionActivityActor(actor: ApprovalDecisionActor) {
  return actor.actorType === "agent"
    ? { actorType: "agent" as const, actorId: actor.agentId, agentId: actor.agentId, runId: actor.runId }
    : { actorType: "user" as const, actorId: actor.actorId };
}

function approvalReviewPathWakes(db: Db, heartbeat: ReturnType<typeof heartbeatService>) {
  const issueApprovalsSvc = issueApprovalService(db);
  const issuesSvc = issueService(db);

  async function lostReviewPathIssueIds(
    companyId: string,
    linkedIssues: Awaited<ReturnType<typeof issueApprovalsSvc.listIssuesForApproval>>,
  ) {
    const attention = await issuesSvc.listReviewAttention(companyId, linkedIssues);
    return new Set(linkedIssues
      .filter((issue) => attention.get(issue.id)?.state === "stalled")
      .map((issue) => issue.id));
  }

  function approvalReviewPathContext(approvalId: string) {
    return {
      reviewPathLost: true,
      reviewPathConsumedRef: approvalId,
      reviewPathInstruction: REVIEW_PATH_RECOVERY_INSTRUCTION,
    };
  }

  async function queueAdditionalApprovalReviewPathWakes(input: {
    approvalId: string;
    approvalStatus: string;
    companyId: string;
    linkedIssues: Awaited<ReturnType<typeof issueApprovalsSvc.listIssuesForApproval>>;
    lostIssueIds: Set<string>;
    alreadyWoken?: { agentId: string; issueId: string } | null;
    requestedBy: ApprovalDecisionActor;
  }) {
    for (const issue of input.linkedIssues) {
      if (!input.lostIssueIds.has(issue.id) || !issue.assigneeAgentId) continue;
      if (
        input.alreadyWoken?.agentId === issue.assigneeAgentId
        && input.alreadyWoken.issueId === issue.id
      ) continue;

      const wakeReason = `approval_${input.approvalStatus}`;
      try {
        const wakeRun = await heartbeat.wakeup(issue.assigneeAgentId, {
          source: "automation",
          triggerDetail: "system",
          reason: wakeReason,
          idempotencyKey: `approval-review-path:${input.approvalId}:${issue.id}:${input.approvalStatus}`,
          payload: {
            approvalId: input.approvalId,
            approvalStatus: input.approvalStatus,
            issueId: issue.id,
            ...approvalReviewPathContext(input.approvalId),
            ...decisionForDetails(input.requestedBy),
          },
          requestedByActorType: input.requestedBy.actorType,
          requestedByActorId: input.requestedBy.actorId,
          contextSnapshot: {
            source: `approval.${input.approvalStatus}`,
            approvalId: input.approvalId,
            approvalStatus: input.approvalStatus,
            issueId: issue.id,
            taskId: issue.id,
            wakeReason,
            ...approvalReviewPathContext(input.approvalId),
          },
        });

        await logActivity(db, {
          companyId: input.companyId,
          ...decisionActivityActor(input.requestedBy),
          action: "approval.review_path_wakeup_queued",
          entityType: "approval",
          entityId: input.approvalId,
          details: {
            ...decisionForDetails(input.requestedBy),
            approvalStatus: input.approvalStatus,
            issueId: issue.id,
            assigneeAgentId: issue.assigneeAgentId,
            wakeRunId: wakeRun?.id ?? null,
          },
        });
      } catch (err) {
        logger.warn(
          { err, approvalId: input.approvalId, issueId: issue.id, agentId: issue.assigneeAgentId },
          "failed to queue review-path wake after approval resolution",
        );
        await logActivity(db, {
          companyId: input.companyId,
          ...decisionActivityActor(input.requestedBy),
          action: "approval.review_path_wakeup_failed",
          entityType: "approval",
          entityId: input.approvalId,
          details: {
            ...decisionForDetails(input.requestedBy),
            approvalStatus: input.approvalStatus,
            issueId: issue.id,
            assigneeAgentId: issue.assigneeAgentId,
            error: err instanceof Error ? err.message : String(err),
          },
        });
      }
    }
  }

  return { approvalReviewPathContext, lostReviewPathIssueIds, queueAdditionalApprovalReviewPathWakes };
}

/**
 * Withdraw an open approval because it is out of date (PAP-749 plan §2, Rule
 * 6). It is never an approval: the gate stays closed. It records who withdrew
 * it and why, logs `approval.cancelled`, and tells the requesting agent. The
 * approval route and the attention close endpoint share this one path. Callers
 * authorize a board user first.
 */
export async function cancelApprovalAndNotify(input: {
  db: Db;
  heartbeat: ReturnType<typeof heartbeatService>;
  approvalId: string;
  userId: string;
  reason?: string | null;
  /** Who the card was for, read before the cancel (PAP-749 plan §6). Omitted: read here. */
  handledFor?: AttentionHandledFor | null;
}) {
  const { db, heartbeat, userId } = input;
  const svc = approvalService(db);
  const existing = await svc.getById(input.approvalId);
  if (!existing) throw notFound("Approval not found");
  if (existing.type === "hire_agent") {
    // Cancelling a hire would leave the pending agent with no decision.
    throw unprocessable("Reject this hire request instead of withdrawing it.", { code: "approval_cancel_unsupported" });
  }
  const alreadyClosed = (approval: typeof existing) => attentionAlreadyClosedError({
    sourceKind: "approval",
    sourceId: approval.id,
    status: approval.status,
    resolvedByUserId: approval.decidedByUserId,
    resolvedAt: approval.decidedAt,
  });
  if (!(resolvableApprovalStatuses as readonly string[]).includes(existing.status)) throw alreadyClosed(existing);
  const reason = input.reason?.trim() || null;
  const handledFor = input.handledFor !== undefined
    ? input.handledFor
    : await attentionHandledFor(db, existing.companyId, { sourceKind: "approval", sourceId: existing.id }, userId);
  const approval = await svc.cancel(existing.id, reason, { cancelledByUserId: userId });
  if (!approval) {
    // A different person resolved it between the read and the write.
    throw alreadyClosed((await svc.getById(existing.id)) ?? existing);
  }

  const reviewPath = approvalReviewPathWakes(db, heartbeat);
  const linkedIssues = await issueApprovalService(db).listIssuesForApproval(approval.id, { companyId: approval.companyId });
  const linkedIssueIds = linkedIssues.map((issue) => issue.id);
  const primaryIssueId = linkedIssueIds[0] ?? null;
  const lostReviewIssueIds = await reviewPath.lostReviewPathIssueIds(approval.companyId, linkedIssues);
  await logActivity(db, {
    companyId: approval.companyId,
    actorType: "user",
    actorId: userId,
    action: "approval.cancelled",
    entityType: "approval",
    entityId: approval.id,
    details: {
      type: approval.type,
      reason,
      requestedByAgentId: approval.requestedByAgentId,
      linkedIssueIds,
      ...attentionHandledDetails(handledFor, "withdrawn", { reason }),
    },
  });

  let primaryReviewPathWakeCovered = false;
  if (approval.requestedByAgentId) {
    const primaryReviewPathContext = primaryIssueId && lostReviewIssueIds.has(primaryIssueId)
      ? reviewPath.approvalReviewPathContext(approval.id)
      : null;
    try {
      const wakeRun = await heartbeat.wakeup(approval.requestedByAgentId, {
        source: "automation",
        triggerDetail: "system",
        reason: "approval_cancelled",
        approvalDecisionWake: true,
        payload: {
          approvalId: approval.id,
          approvalStatus: approval.status,
          reason,
          issueId: primaryIssueId,
          issueIds: linkedIssueIds,
          ...(primaryReviewPathContext ?? {}),
        },
        requestedByActorType: "user",
        requestedByActorId: userId,
        contextSnapshot: {
          source: "approval.cancelled",
          approvalId: approval.id,
          approvalStatus: approval.status,
          issueId: primaryIssueId,
          issueIds: linkedIssueIds,
          taskId: primaryIssueId,
          wakeReason: "approval_cancelled",
          ...(primaryReviewPathContext ?? {}),
        },
      });
      primaryReviewPathWakeCovered = Boolean(wakeRun && primaryReviewPathContext);
      await logActivity(db, {
        companyId: approval.companyId,
        actorType: "user",
        actorId: userId,
        action: "approval.requester_wakeup_queued",
        entityType: "approval",
        entityId: approval.id,
        details: { requesterAgentId: approval.requestedByAgentId, wakeRunId: wakeRun?.id ?? null, linkedIssueIds },
      });
    } catch (err) {
      logger.warn(
        { err, approvalId: approval.id, requestedByAgentId: approval.requestedByAgentId },
        "failed to queue requester wakeup after approval cancel",
      );
      await logActivity(db, {
        companyId: approval.companyId,
        actorType: "user",
        actorId: userId,
        action: "approval.requester_wakeup_failed",
        entityType: "approval",
        entityId: approval.id,
        details: {
          requesterAgentId: approval.requestedByAgentId,
          linkedIssueIds,
          error: err instanceof Error ? err.message : String(err),
        },
      });
    }
  }

  await reviewPath.queueAdditionalApprovalReviewPathWakes({
    approvalId: approval.id,
    approvalStatus: approval.status,
    companyId: approval.companyId,
    linkedIssues,
    lostIssueIds: lostReviewIssueIds,
    alreadyWoken: primaryReviewPathWakeCovered && approval.requestedByAgentId && primaryIssueId
      ? { agentId: approval.requestedByAgentId, issueId: primaryIssueId }
      : null,
    requestedBy: { actorType: "user", actorId: userId },
  });
  return { approval, issueId: primaryIssueId };
}

export function approvalRoutes(
  db: Db,
  options: { pluginWorkerManager?: PluginWorkerManager } = {},
) {
  const router = Router();
  router.param("id", async (req, res, next, id) => {
    try {
      // An agent's first read of an approval names the agent's own company: a row of another company is never fetched,
      // and its id reads as not found. A person's read is by id, as before.
      const agentCompanyId = req.actor.type === "agent" ? req.actor.companyId?.trim() || null : undefined;
      if (agentCompanyId === null || !(await canActorReadApproval(db, req.actor, id, agentCompanyId))) {
        res.status(404).json({ error: "Approval not found" });
        return;
      }
      next();
    } catch (error) { next(error); }
  });
  const svc = approvalService(db);
  const access = accessService(db);
  const heartbeat = heartbeatService(db, {
    pluginWorkerManager: options.pluginWorkerManager,
  });
  const issueApprovalsSvc = issueApprovalService(db);
  const { approvalReviewPathContext, lostReviewPathIssueIds, queueAdditionalApprovalReviewPathWakes } =
    approvalReviewPathWakes(db, heartbeat);

  type AgentApprovalDecider = { companyId: string; agentId: string; runId?: string };
  type ApprovalRecord = typeof approvals.$inferSelect;

  /** An agent holding a person's unscoped approvals:decide grant acts as that person. */
  async function agentApprovalDecider(req: Request) {
    if (req.actor.type !== "agent" || !req.actor.agentId || !req.actor.companyId) return null;
    const agent: AgentApprovalDecider = { companyId: req.actor.companyId, agentId: req.actor.agentId, runId: req.actor.runId };
    const grantor = await agentPermissionGrantActor(db, agent, "approvals:decide");
    if (!grantor) return null;
    if (req.actor.keyScope && req.actor.keyScope.kind !== "standard")
      throw forbidden("Scoped credentials cannot use the approvals:decide grant");
    return { agent, grantor };
  }

  // Fork: the immutable submitting agent comes from the approval.created activity row.
  async function approvalSubmittedByAgentId(database: Db, approval: ApprovalRecord) {
    const [row] = await database.select({
      actorType: activityLog.actorType,
      actorId: activityLog.actorId,
      agentId: activityLog.agentId,
    }).from(activityLog).where(and(
      eq(activityLog.companyId, approval.companyId),
      eq(activityLog.entityType, "approval"),
      eq(activityLog.entityId, approval.id),
      eq(activityLog.action, "approval.created"),
    )).limit(1);
    if (!row || row.actorType !== "agent") return null;
    return row.agentId ?? row.actorId;
  }

  // Fork: only a positive person recipient (budget owner for budget overrides) may be represented.
  async function approvalPositiveRecipient(database: Db, approval: ApprovalRecord) {
    if (approval.type === "budget_override_required") {
      const config = await loadCompanyAttentionConfig(database, approval.companyId);
      return config.budgetOwnerUserId ?? null;
    }
    const card = await resolveAttentionCardAudience(database, approval.companyId, {
      sourceKind: "approval", sourceId: approval.id,
    });
    return card?.audience.kind === "user" ? card.audience.userId ?? null : null;
  }

  /**
   * Fork: every check a delegated approval decision must pass, run again inside
   * the decision transaction after its approval lock.
   */
  async function assertDelegatedApprovalDecisionAllowed(
    database: Db,
    approval: ApprovalRecord,
    decider: AgentApprovalDecider,
    req: Request,
    originalActor: Express.Request["actor"],
    options: { lockGrant?: boolean } = {},
  ) {
    // Fork: inside the decision transaction the grant read locks its row FOR SHARE after locking the agent row FOR KEY SHARE.
    const grantor = await agentPermissionGrantActor(database, decider, "approvals:decide", options);
    if (!grantor || grantor.userId !== req.actor.userId)
      throw forbidden("The approvals:decide grant is no longer valid");
    if (!(await canActorReadApproval(database, originalActor, approval.id)) ||
        !(await canActorReadApproval(database, req.actor, approval.id)))
      throw notFound("Approval not found");
    if (approval.requestedByAgentId === decider.agentId ||
        (await approvalSubmittedByAgentId(database, approval)) === decider.agentId)
      throw forbidden("An agent cannot decide an approval it requested");
    if (await approvalPositiveRecipient(database, approval) !== req.actor.userId)
      throw forbidden("The granting person is not the recipient of this approval");
    if (approval.type === "budget_override_required") {
      // Fork: the generic routes refuse budget overrides for everyone (refuseBudgetOverrideDecision); a delegated agent is refused first, because delegation does not reach the budget incident's resolve route.
      throw forbidden(
        "An agent cannot decide a budget override as its person. The budget owner decides it directly, through the budget incident's resolve route.",
      );
    }
    // Fork: a hire that sets or raises a monthly budget is a person's spending decision, not the agent's.
    const monthlyBudget = approval.type === "hire_agent" ? approval.payload?.budgetMonthlyCents : undefined;
    if (typeof monthlyBudget === "number" && monthlyBudget > 0) {
      throw forbidden(
        "An agent cannot decide a hire that sets or raises a monthly budget. Ask the person who requested this hire to decide it directly.",
      );
    }
  }

  function delegatedDecisionHooks(input: {
    decider: AgentApprovalDecider;
    req: Request;
    originalActor: Express.Request["actor"];
    decidedByUserId: string;
    action: "approval.approved" | "approval.rejected";
    details: Record<string, unknown>;
  }): ApprovalResolutionHooks {
    return {
      beforeWrite: async (tx, current) => {
        await assertDelegatedApprovalDecisionAllowed(tx, current, input.decider, input.req, input.originalActor, { lockGrant: true });
      },
      afterWrite: async (tx, decided) => {
        const linkedIssues = input.action === "approval.approved"
          ? await tx.select({ id: issueApprovals.issueId }).from(issueApprovals).where(and(
              eq(issueApprovals.companyId, decided.companyId),
              eq(issueApprovals.approvalId, decided.id),
            ))
          : [];
        // Fork: the decision and its attribution activity row share one transaction.
        await logActivityAfterCommit(tx, {
          companyId: decided.companyId,
          actorType: "user",
          actorId: decided.decidedByUserId ?? input.decidedByUserId,
          agentId: input.decider.agentId,
          action: input.action,
          entityType: "approval",
          entityId: decided.id,
          details: {
            ...input.details,
            ...(input.action === "approval.approved"
              ? { linkedIssueIds: linkedIssues.map((row) => row.id) }
              : {}),
            decidedByAgentId: input.decider.agentId,
          },
        });
      },
    };
  }

  // Fork: a budget override approval is decided only through the budget incident
  // resolve route, which settles the incident and updates the limit on the
  // policy. Refuse the generic approve/reject routes so a status change alone
  // cannot leave the incident open or claim a limit raise that did not happen.
  async function refuseBudgetOverrideDecision(
    approval: { id: string; companyId: string; type: string },
    action: "approve" | "reject",
  ) {
    if (approval.type !== "budget_override_required") return;
    const [incident] = await db
      .select({ id: budgetIncidents.id })
      .from(budgetIncidents)
      .where(and(eq(budgetIncidents.companyId, approval.companyId), eq(budgetIncidents.approvalId, approval.id)))
      .limit(1);
    const resolvePath = incident
      ? `/api/companies/${approval.companyId}/budget-incidents/${incident.id}/resolve`
      : `/api/companies/${approval.companyId}/budget-incidents/:incidentId/resolve`;
    throw conflict(
      `Budget override approvals are decided through POST ${resolvePath} with action "raise_budget_and_resume" to approve or "keep_paused" to reject; POST /approvals/:id/${action} is not supported for this type.`,
    );
  }

  /** Who an approval card is for, read before a person decides it (PAP-749 plan §6). */
  async function approvalHandledFor(id: string, userId: string | null | undefined) {
    const approval = await svc.getById(id);
    return approval
      ? attentionHandledFor(db, approval.companyId, { sourceKind: "approval", sourceId: id }, userId)
      : null;
  }

  /**
   * The approval, when the actor may reach its company. With `companyId` (an agent's own company), the read names that
   * company, so no row of another company is fetched; a person's read is by id, as before.
   */
  async function requireApprovalAccess(req: Request, id: string, companyId?: string) {
    const approval = companyId ? await svc.getByIdInCompany(companyId, id) : await svc.getById(id);
    if (!approval || !hasCompanyAccess(req, approval.companyId)) {
      return null;
    }
    assertCompanyAccess(req, approval.companyId);
    return approval;
  }

  async function assertApprovalAccessAllowed(req: Request, res: any, companyId: string) {
    const decision = await access.decide({
      actor: req.actor,
      action: "company_scope:read",
      resource: { type: "company", companyId },
    });
    if (decision.allowed) return true;
    res.status(403).json({ error: "Approvals are outside this actor's authorization boundary" });
    return false;
  }

  async function assertApprovalMutationAllowedByRunContext(req: Request, res: any, companyId: string) {
    if (req.actor.type !== "agent") return true;
    const runId = req.actor.runId?.trim();
    if (!runId || !req.actor.agentId) return true;

    const run = await db
      .select({
        id: heartbeatRuns.id,
        companyId: heartbeatRuns.companyId,
        agentId: heartbeatRuns.agentId,
        contextSnapshot: heartbeatRuns.contextSnapshot,
      })
      .from(heartbeatRuns)
      // Read in the approval's company only: a run of another company was never this check's, and is not fetched.
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))
      .then((rows) => rows[0] ?? null);
    if (!run || run.companyId !== companyId || run.agentId !== req.actor.agentId) return true;
    if (!isStatusOnlyRecoveryContext(run.contextSnapshot)) return true;

    res.status(403).json({
      error: "Status-only recovery runs cannot create or modify approvals",
      details: {
        companyId,
        runId: run.id,
        recoveryIntent: "status_only",
        resumeRequiresNormalModel: true,
      },
    });
    return false;
  }

  router.get("/companies/:companyId/approvals", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    const readConditionPromise = approvalReadSqlCondition(db, req.actor);
    readConditionPromise.catch(() => {});
    if (!(await assertApprovalAccessAllowed(req, res, companyId))) return;
    const status = req.query.status as string | undefined;
    const result = await svc.list(companyId, status, await readConditionPromise);
    res.json(result.map((approval) => redactApprovalPayload(approval)));
  });

  router.get("/approvals/:id", async (req, res) => {
    const id = req.params.id as string;
    const approval = await getAccessibleResource(req, res, svc.getById(id), "Approval not found");
    if (!approval) return;
    if (!(await assertApprovalAccessAllowed(req, res, approval.companyId))) return;
    res.json(redactApprovalPayload(approval));
  });

  router.post("/companies/:companyId/approvals", validate(createApprovalSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    if (!(await assertApprovalAccessAllowed(req, res, companyId))) return;
    if (!(await assertApprovalMutationAllowedByRunContext(req, res, companyId))) return;
    const rawIssueIds = req.body.issueIds;
    const issueIds = Array.isArray(rawIssueIds)
      ? rawIssueIds.filter((value: unknown): value is string => typeof value === "string")
      : [];
    const uniqueIssueIds = Array.from(new Set(issueIds));
    const { issueIds: _issueIds, ...approvalInput } = req.body;
    // Linking an approval into a person's chat with their primary agent writes to it, as /issues/:id/approvals does.
    if (!primaryAgentRuleAlwaysAllows(req.actor)) {
      for (const issueId of uniqueIssueIds) await assertMayWriteConversation(db, req, await gatedIssueByReference(db, issueId));
    }

    const actor = getActorInfo(req);
    const approval = await svc.create(companyId, {
      ...approvalInput,
      requestedByUserId: actor.actorType === "user" ? actor.actorId : null,
      // Fork: the authenticated submitting agent is the requester; callers cannot choose another agent's identity.
      requestedByAgentId:
        actor.actorType === "agent" ? actor.actorId : approvalInput.requestedByAgentId ?? null,
      status: "pending",
      decisionNote: null,
      decidedByUserId: null,
      decidedAt: null,
      updatedAt: new Date(),
    }, "submitted");

    if (uniqueIssueIds.length > 0) {
      await issueApprovalsSvc.linkManyForApproval(approval.id, uniqueIssueIds, {
        agentId: actor.agentId,
        userId: actor.actorType === "user" ? actor.actorId : null,
      });
    }

    await logActivity(db, {
      companyId,
      actorType: actor.actorType,
      actorId: actor.actorId,
      agentId: actor.agentId,
      action: "approval.created",
      entityType: "approval",
      entityId: approval.id,
      details: { type: approval.type, issueIds: uniqueIssueIds },
    });

    res.status(201).json(redactApprovalPayload(approval));
  });

  router.get("/approvals/:id/issues", async (req, res) => {
    const id = req.params.id as string;
    const approval = await getAccessibleResource(req, res, svc.getById(id), "Approval not found");
    if (!approval) return;
    if (!(await assertApprovalAccessAllowed(req, res, approval.companyId))) return;
    const issues = await issueApprovalsSvc.listIssuesForApproval(id, { companyId: approval.companyId });
    res.json(issues);
  });

  /**
   * Who may decide an approval. A person with board access, as today. An agent only when it is a person's own primary
   * agent deciding a `request_board_approval` (not a record review) or an `approve_ceo_strategy` that is that
   * person's, with their own switch on, in a run their own chat message started (see owner-primary-agent-answers).
   * Every other agent is refused as today. The whole check runs again under the approval's row lock.
   */
  async function authorizeApprovalDecision(req: Request, res: any, id: string) {
    if (req.actor.type !== "agent") {
      assertBoard(req);
      const found = await requireApprovalAccess(req, id);
      if (!found) {
        res.status(404).json({ error: "Approval not found" });
        return null;
      }
      await assertMayResolveApproval(db, req, found);
      const decider: ApprovalDecisionActor = { actorType: "user", actorId: req.actor.userId ?? "board" };
      return { found, owner: null, decider, decidedBy: req.actor.userId ?? "board" } as const;
    }
    // The read names the agent's own company, as the route's id check does: an approval of another company is never
    // fetched. Then the company check holds for an agent exactly as for a person
    // (requireApprovalAccess: assertCompanyAccess, which for an agent acting for a person also needs that person's
    // active, non-viewer membership there). A status-only recovery run may not decide it, as it may not make one.
    const agentCompanyId = req.actor.companyId?.trim();
    const found = agentCompanyId ? await requireApprovalAccess(req, id, agentCompanyId) : null;
    if (!found) {
      assertBoard(req);
      res.status(404).json({ error: "Approval not found" });
      return null;
    }
    if (!(await assertApprovalMutationAllowedByRunContext(req, res, found.companyId))) return null;
    const card = { sourceKind: "approval" as const, approval: found };
    const outcome = await evaluateOwnerPrimaryAgentAnswer(db, { actor: req.actor, companyId: found.companyId, card });
    if (outcome.kind === "not_applicable") {
      assertBoard(req);
      return null;
    }
    if (outcome.kind === "refused") {
      res.status(outcome.status).json({ error: outcome.message, code: outcome.code, details: { code: outcome.code, ...outcome.details } });
      return null;
    }
    const owner = outcome;
    const beforeDecision = async (locked: typeof found, database: Db) => {
      const again = await evaluateOwnerPrimaryAgentAnswer(database, {
        actor: req.actor,
        companyId: found.companyId,
        card: { sourceKind: "approval", approval: locked },
        lock: true,
      });
      if (again.kind === "refused") throw forbidden(again.message, { code: again.code, ...again.details });
      if (again.kind !== "eligible" || again.forUserId !== owner.forUserId) {
        throw forbidden("This approval is no longer one this agent may decide for the person", { code: "board_access_required" });
      }
    };
    const decider: ApprovalDecisionActor = { actorType: "agent", actorId: owner.agentId, agentId: owner.agentId, runId: owner.runId,
      forUserId: owner.forUserId };
    return {
      found,
      owner: { ...owner, beforeDecision },
      decider,
      decidedBy: { agentId: owner.agentId, runId: owner.runId, forUserId: owner.forUserId },
    } as const;
  }

  type AuthorizedApprovalDecision = NonNullable<Awaited<ReturnType<typeof authorizeApprovalDecision>>>;

  /** Capture the receipt before the decision. Only a person's own click logs after the decision commits. */
  async function decisionRecord(
    { found, owner, decider }: AuthorizedApprovalDecision,
    userId: string | null | undefined,
    outcome: "approved" | "rejected" | "revision_requested",
    note?: string | null,
  ) {
    if (!owner) return { handledFor: await approvalHandledFor(found.id, userId), hooks: null };
    const handledFor = await ownerPrimaryAgentHandledFor(db, found.companyId, { sourceKind: "approval", sourceId: found.id },
      { agentId: owner.agentId, forUserId: owner.forUserId });
    const afterWrite = async (tx: Db, decided: ApprovalRecord) => {
      const linkedIssues = outcome === "approved"
        ? await issueApprovalService(tx).listIssuesForApproval(decided.id, { companyId: decided.companyId })
        : [];
      await logActivityAfterCommit(tx, {
        companyId: decided.companyId,
        ...decisionActivityActor(decider),
        action: `approval.${outcome}`,
        entityType: "approval",
        entityId: decided.id,
        details: {
          type: decided.type,
          ...(outcome === "approved" ? {
            requestedByAgentId: decided.requestedByAgentId,
            linkedIssueIds: linkedIssues.map(issue => issue.id),
          } : {}),
          answeredForUserId: owner.forUserId,
          originCommentId: owner.originCommentId,
          ownerAudienceReason: owner.audienceReason,
          resolverAuthorizationReason: "allow_owner_primary_agent",
          ...attentionHandledDetails(handledFor, outcome, { reason: note }),
        },
      });
    };
    return { handledFor, hooks: { beforeDecision: owner.beforeDecision, afterWrite } };
  }

  /**
   * The one fork on approve and reject, taken once, before any check. An agent holding a person's unscoped
   * approvals:decide grant (agentApprovalDecider) decides as that person, through the grant path, whole: its refusals
   * are final, and the owner-agent path is never tried before, after or inside it. An agent with no grant takes the
   * owner-agent path (authorizeApprovalDecision), whole, and nothing else. A person takes the person path.
   */
  function takesOwnerAgentPath(req: Request, delegation: Awaited<ReturnType<typeof agentApprovalDecider>>) {
    return !delegation && req.actor.type === "agent";
  }

  router.post("/approvals/:id/approve", validate(resolveApprovalSchema), async (req, res) => {
    const originalActor = req.actor;
    const delegation = await agentApprovalDecider(req);
    const agentDecider = delegation?.agent ?? null;
    const id = req.params.id as string;
    let decider: ApprovalDecisionActor;
    let handledFor: AttentionHandledFor | null;
    let decided: Awaited<ReturnType<typeof svc.approve>>;
    if (takesOwnerAgentPath(req, delegation)) {
      const authorized = await authorizeApprovalDecision(req, res, id);
      if (!authorized) return;
      await refuseBudgetOverrideDecision(authorized.found, "approve");
      decider = authorized.decider;
      // Who the card was for, read before the decision (PAP-749 plan §6).
      const record = await decisionRecord(authorized, req.actor.userId, "approved");
      handledFor = record.handledFor;
      decided = record.hooks
        ? await svc.decideForPerson(authorized.found.companyId, id, "approved", authorized.decidedBy as Exclude<typeof authorized.decidedBy, string>,
          req.body.decisionNote, record.hooks)
        : await svc.approve(id, authorized.decidedBy as string, req.body.decisionNote);
    } else {
      if (delegation) {
        const rawApproval = await svc.getById(id);
        if (!rawApproval || !hasCompanyAccess(req, rawApproval.companyId)) {
          res.status(404).json({ error: "Approval not found" });
          return;
        }
        // Fork: the original agent's responsible-user write restrictions and status-only guard apply before swapping to the grantor.
        // Fork: missing and cross-company approvals share the 404 above; this second step keeps the write-path membership checks.
        assertCompanyAccess(req, rawApproval.companyId);
        if (!(await assertApprovalMutationAllowedByRunContext(req, res, rawApproval.companyId))) return;
        req.actor = delegation.grantor;
      }
      assertBoard(req);
      const found = await requireApprovalAccess(req, id);
      if (!found) {
        res.status(404).json({ error: "Approval not found" });
        return;
      }
      if (agentDecider)
        await assertDelegatedApprovalDecisionAllowed(db, found, agentDecider, req, originalActor);
      await assertMayResolveApproval(db, req, found);
      await refuseBudgetOverrideDecision(found, "approve");
      const decidedByUserId = req.actor.userId ?? "board";
      decider = { actorType: "user", actorId: decidedByUserId };
      // Who the card was for, read before the decision (PAP-749 plan §6).
      handledFor = await approvalHandledFor(id, req.actor.userId);
      // Fork: delegated decisions validate and write their activity in the decision transaction.
      const hooks = agentDecider ? delegatedDecisionHooks({
        decider: agentDecider,
        req,
        originalActor,
        decidedByUserId,
        action: "approval.approved",
        details: {
          type: found.type,
          requestedByAgentId: found.requestedByAgentId,
          ...attentionHandledDetails(handledFor, "approved"),
        },
      }) : undefined;
      decided = agentDecider
        ? await svc.approve(id, decidedByUserId, req.body.decisionNote, hooks)
        : await svc.approve(id, decidedByUserId, req.body.decisionNote);
    }
    const { approval, applied } = decided;

    if (applied) {
      const linkedIssues = await issueApprovalsSvc.listIssuesForApproval(approval.id, { companyId: approval.companyId });
      const linkedIssueIds = linkedIssues.map((issue) => issue.id);
      const primaryIssueId = linkedIssueIds[0] ?? null;
      const lostReviewIssueIds = await lostReviewPathIssueIds(approval.companyId, linkedIssues);
      const primaryReviewPathContext = primaryIssueId && lostReviewIssueIds.has(primaryIssueId)
        ? approvalReviewPathContext(approval.id)
        : null;

      // Both agent paths write their activity inside the decision transaction.
      if (!agentDecider && decider.actorType === "user") {
        await logActivity(db, {
          companyId: approval.companyId,
          ...decisionActivityActor(decider),
          action: "approval.approved",
          entityType: "approval",
          entityId: approval.id,
          details: {
            type: approval.type,
            requestedByAgentId: approval.requestedByAgentId,
            linkedIssueIds,
            ...attentionHandledDetails(handledFor, "approved"),
          },
        });
      }

      let primaryReviewPathWakeCovered = false;
      if (approval.requestedByAgentId) {
        try {
          // Named for the deciding agent when a person's own primary agent decided: like any agent's wake, it is
          // admitted by the agent-interaction delivery rules when its run is claimed, and a refusal there stays the
          // agent's (agent-interaction-delivery.ts); it is never sent again as a person's wake.
          const wakeRun = await heartbeat.wakeup(approval.requestedByAgentId, {
            source: "automation",
            triggerDetail: "system",
            reason: "approval_approved",
            approvalDecisionWake: true,
            payload: {
              approvalId: approval.id,
              approvalStatus: approval.status,
              issueId: primaryIssueId,
              issueIds: linkedIssueIds,
              ...(primaryReviewPathContext ?? {}),
              ...decisionForDetails(decider),
            },
            requestedByActorType: decider.actorType,
            requestedByActorId: decider.actorId,
            contextSnapshot: {
              source: "approval.approved",
              approvalId: approval.id,
              approvalStatus: approval.status,
              issueId: primaryIssueId,
              issueIds: linkedIssueIds,
              taskId: primaryIssueId,
              wakeReason: "approval_approved",
              ...(primaryReviewPathContext ?? {}),
            },
          });
          primaryReviewPathWakeCovered = Boolean(wakeRun && primaryReviewPathContext);

          await logActivity(db, {
            companyId: approval.companyId,
            ...decisionActivityActor(decider),
            action: "approval.requester_wakeup_queued",
            entityType: "approval",
            entityId: approval.id,
            details: {
              requesterAgentId: approval.requestedByAgentId,
              wakeRunId: wakeRun?.id ?? null,
              linkedIssueIds,
              ...decisionForDetails(decider),
            },
          });
        } catch (err) {
          logger.warn(
            {
              err,
              approvalId: approval.id,
              requestedByAgentId: approval.requestedByAgentId,
            },
            "failed to queue requester wakeup after approval",
          );
          await logActivity(db, {
            companyId: approval.companyId,
            ...decisionActivityActor(decider),
            action: "approval.requester_wakeup_failed",
            entityType: "approval",
            entityId: approval.id,
            details: {
              requesterAgentId: approval.requestedByAgentId,
              linkedIssueIds,
              ...decisionForDetails(decider),
              error: err instanceof Error ? err.message : String(err),
            },
          });
        }
      }

      await queueAdditionalApprovalReviewPathWakes({
        approvalId: approval.id,
        approvalStatus: approval.status,
        companyId: approval.companyId,
        linkedIssues,
        lostIssueIds: lostReviewIssueIds,
        alreadyWoken: primaryReviewPathWakeCovered && approval.requestedByAgentId && primaryIssueId
          ? { agentId: approval.requestedByAgentId, issueId: primaryIssueId }
          : null,
        requestedBy: decider,
      });
    }

    res.json(redactApprovalPayload(approval));
  });

  router.post("/approvals/:id/reject", validate(resolveApprovalSchema), async (req, res) => {
    const originalActor = req.actor;
    const delegation = await agentApprovalDecider(req);
    const agentDecider = delegation?.agent ?? null;
    const id = req.params.id as string;
    let decider: ApprovalDecisionActor;
    let handledFor: AttentionHandledFor | null;
    let decided: Awaited<ReturnType<typeof svc.reject>>;
    if (takesOwnerAgentPath(req, delegation)) {
      const authorized = await authorizeApprovalDecision(req, res, id);
      if (!authorized) return;
      await refuseBudgetOverrideDecision(authorized.found, "reject");
      decider = authorized.decider;
      const record = await decisionRecord(authorized, req.actor.userId, "rejected", req.body.decisionNote);
      handledFor = record.handledFor;
      decided = record.hooks
        ? await svc.decideForPerson(authorized.found.companyId, id, "rejected", authorized.decidedBy as Exclude<typeof authorized.decidedBy, string>,
          req.body.decisionNote, record.hooks)
        : await svc.reject(id, authorized.decidedBy as string, req.body.decisionNote);
    } else {
      if (delegation) {
        const rawApproval = await svc.getById(id);
        if (!rawApproval || !hasCompanyAccess(req, rawApproval.companyId)) {
          res.status(404).json({ error: "Approval not found" });
          return;
        }
        // Fork: the original agent's responsible-user write restrictions and status-only guard apply before swapping to the grantor.
        // Fork: missing and cross-company approvals share the 404 above; this second step keeps the write-path membership checks.
        assertCompanyAccess(req, rawApproval.companyId);
        if (!(await assertApprovalMutationAllowedByRunContext(req, res, rawApproval.companyId))) return;
        req.actor = delegation.grantor;
      }
      assertBoard(req);
      const found = await requireApprovalAccess(req, id);
      if (!found) {
        res.status(404).json({ error: "Approval not found" });
        return;
      }
      if (agentDecider)
        await assertDelegatedApprovalDecisionAllowed(db, found, agentDecider, req, originalActor);
      await assertMayResolveApproval(db, req, found);
      await refuseBudgetOverrideDecision(found, "reject");
      const decidedByUserId = req.actor.userId ?? "board";
      decider = { actorType: "user", actorId: decidedByUserId };
      handledFor = await approvalHandledFor(id, req.actor.userId);
      // Fork: delegated decisions validate and write their activity in the decision transaction.
      const hooks = agentDecider ? delegatedDecisionHooks({
        decider: agentDecider,
        req,
        originalActor,
        decidedByUserId,
        action: "approval.rejected",
        details: {
          type: found.type,
          ...attentionHandledDetails(handledFor, "rejected", { reason: req.body.decisionNote }),
        },
      }) : undefined;
      decided = agentDecider
        ? await svc.reject(id, decidedByUserId, req.body.decisionNote, hooks)
        : await svc.reject(id, decidedByUserId, req.body.decisionNote);
    }
    const { approval, applied } = decided;

    if (applied) {
      const linkedIssues = await issueApprovalsSvc.listIssuesForApproval(approval.id, { companyId: approval.companyId });
      const lostReviewIssueIds = await lostReviewPathIssueIds(approval.companyId, linkedIssues);
      // Both agent paths write their activity inside the decision transaction.
      if (!agentDecider && decider.actorType === "user") {
        await logActivity(db, {
          companyId: approval.companyId,
          ...decisionActivityActor(decider),
          action: "approval.rejected",
          entityType: "approval",
          entityId: approval.id,
          details: {
            type: approval.type,
            ...attentionHandledDetails(handledFor, "rejected", { reason: req.body.decisionNote }),
          },
        });
      }
      await queueAdditionalApprovalReviewPathWakes({
        approvalId: approval.id,
        approvalStatus: approval.status,
        companyId: approval.companyId,
        linkedIssues,
        lostIssueIds: lostReviewIssueIds,
        requestedBy: decider,
      });
    }

    res.json(redactApprovalPayload(approval));
  });

  router.post(
    "/approvals/:id/request-revision",
    validate(requestApprovalRevisionSchema),
    async (req, res) => {
      const id = req.params.id as string;
      const authorized = await authorizeApprovalDecision(req, res, id);
      if (!authorized) return;
      const { decider } = authorized;
      const { handledFor, hooks } = await decisionRecord(authorized, req.actor.userId, "revision_requested", req.body.decisionNote);
      const approval = hooks
        ? await svc.requestRevision(id, authorized.decidedBy, req.body.decisionNote,
          { ...hooks, companyId: authorized.found.companyId })
        : await svc.requestRevision(id, authorized.decidedBy, req.body.decisionNote);

      if (!hooks) {
        await logActivity(db, {
          companyId: approval.companyId,
          ...decisionActivityActor(decider),
          action: "approval.revision_requested",
          entityType: "approval",
          entityId: approval.id,
          details: {
            type: approval.type,
            ...attentionHandledDetails(handledFor, "revision_requested", { reason: req.body.decisionNote }),
          },
        });
      }

      res.json(redactApprovalPayload(approval));
    },
  );

  // Withdraw an out-of-date approval (PAP-749 plan §2, Rule 6). Board users
  // only; it never approves. 409 when it was already resolved.
  router.post("/approvals/:id/cancel", validate(cancelApprovalSchema), async (req, res) => {
    assertBoard(req);
    const id = req.params.id as string;
    const found = await requireApprovalAccess(req, id);
    if (!found) {
      res.status(404).json({ error: "Approval not found" });
      return;
    }
    await assertMayResolveApproval(db, req, found);
    if (!req.actor.userId) {
      res.status(403).json({ error: "User context required" });
      return;
    }
    const { approval } = await cancelApprovalAndNotify({
      db, heartbeat, approvalId: id, userId: req.actor.userId, reason: req.body.reason,
    });
    res.json(redactApprovalPayload(approval));
  });

  router.post("/approvals/:id/resubmit", validate(resubmitApprovalSchema), async (req, res) => {
    const id = req.params.id as string;
    const existing = await getAccessibleResource(req, res, svc.getById(id), "Approval not found");
    if (!existing) return;
    if (!(await assertApprovalMutationAllowedByRunContext(req, res, existing.companyId))) return;

    if (req.actor.type === "agent" && req.actor.agentId !== existing.requestedByAgentId) {
      res.status(403).json({ error: "Only requesting agent can resubmit this approval" });
      return;
    }

    const approval = await svc.resubmit(id, req.body.payload);
    const actor = getActorInfo(req);
    await logActivity(db, {
      companyId: approval.companyId,
      actorType: actor.actorType,
      actorId: actor.actorId,
      agentId: actor.agentId,
      action: "approval.resubmitted",
      entityType: "approval",
      entityId: approval.id,
      details: { type: approval.type },
    });
    res.json(redactApprovalPayload(approval));
  });

  router.get("/approvals/:id/comments", async (req, res) => {
    const id = req.params.id as string;
    const approval = await getAccessibleResource(req, res, svc.getById(id), "Approval not found");
    if (!approval) return;
    const comments = await svc.listComments(id, { companyId: approval.companyId });
    res.json(comments);
  });

  router.post("/approvals/:id/comments", validate(addApprovalCommentSchema), async (req, res) => {
    const id = req.params.id as string;
    const approval = await getAccessibleResource(req, res, svc.getById(id), "Approval not found");
    if (!approval) return;
    if (!(await assertApprovalMutationAllowedByRunContext(req, res, approval.companyId))) return;
    const actor = getActorInfo(req);
    const comment = await svc.addComment(id, req.body.body, {
      agentId: actor.agentId ?? undefined,
      userId: actor.actorType === "user" ? actor.actorId : undefined,
    });

    await logActivity(db, {
      companyId: approval.companyId,
      actorType: actor.actorType,
      actorId: actor.actorId,
      agentId: actor.agentId,
      action: "approval.comment_added",
      entityType: "approval",
      entityId: approval.id,
      details: { commentId: comment.id },
    });

    res.status(201).json(comment);
  });

  return router;
}
