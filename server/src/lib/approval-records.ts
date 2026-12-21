import { notifyToolReviewChange } from "../services/tool-review-work-notifications.js";
import { writeApprovalChange } from "../services/approval-work-notifications.js";
import { and, eq, inArray, type SQL } from "drizzle-orm";
import { activityLog, approvals, type Db } from "@paperclipai/db";
import { notFound, unprocessable } from "../errors.js";

export const resolvableApprovalStatuses = ["pending", "revision_requested"];

/**
 * Who decides an approval: a person (their user id), or a person's own primary agent deciding for them (their own
 * switch on). For an agent, decided_by_user_id stays empty and decided_by_agent_id, decided_by_run_id and
 * decided_for_user_id name the agent, its run and the person.
 */
export type ApprovalDecider = string | { agentId: string; runId: string; forUserId: string };

export function approvalDeciderColumns(decider: ApprovalDecider) {
  return typeof decider === "string"
    ? { decidedByUserId: decider, decidedByAgentId: null, decidedByRunId: null, decidedForUserId: null }
    : { decidedByUserId: null, decidedByAgentId: decider.agentId, decidedByRunId: decider.runId, decidedForUserId: decider.forUserId };
}

// Fork: hooks let a delegated approval decision validate its grant and write attribution in the decision transaction.
export type ApprovalResolutionHooks = {
  beforeWrite?: (database: Db, approval: typeof approvals.$inferSelect) => Promise<void>;
  afterWrite?: (database: Db, approval: typeof approvals.$inferSelect) => Promise<void>;
};

// Fork: the immutable submitting agent comes from the approval.created activity row.
export async function approvalSubmittedByAgentId(database: Db, approval: { companyId: string; id: string }) {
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

export function approvalResolutionRecords(db: Db) {
  const canResolveStatuses = new Set(resolvableApprovalStatuses);
  const resolvableStatuses = resolvableApprovalStatuses;
  type ApprovalRecord = typeof approvals.$inferSelect;
  type ResolutionResult = { approval: ApprovalRecord; applied: boolean };
  /** The approval by its id; with `companyId`, only within that company (the path of an agent's decision). */
  async function getExistingApproval(id: string, database: Db = db, companyId?: string) {
    const existing = await database
      .select()
      .from(approvals)
      .where(companyId ? and(eq(approvals.companyId, companyId), eq(approvals.id, id)) : eq(approvals.id, id))
      .then((rows) => rows[0] ?? null);
    if (!existing) throw notFound("Approval not found");
    return existing;
  }

  async function resolveApproval(
    id: string,
    targetStatus: "approved" | "rejected",
    decidedBy: ApprovalDecider,
    decisionNote: string | null | undefined,
    database: Db = db,
    beforeDecision?: (approval: ApprovalRecord) => Promise<void>,
    hooks?: ApprovalResolutionHooks,
    /** Every read, lock and write of the decision stays in this company (required for an agent's decision). */
    companyId?: string,
  ): Promise<ResolutionResult> {
    if (typeof decidedBy !== "string" && !companyId) throw unprocessable("An agent's decision needs the approval's company");
    const scoped = (condition: SQL) => companyId ? and(eq(approvals.companyId, companyId), condition)! : condition;
    // A decision preflight must see the exact proposal that will be resolved in this transaction.
    if (beforeDecision) await database.select({ id: approvals.id }).from(approvals).where(scoped(eq(approvals.id, id))).for("update");
    const existing = await getExistingApproval(id, database, companyId);
    if (!canResolveStatuses.has(existing.status)) {
      if (existing.status === targetStatus) {
        return { approval: existing, applied: false };
      }
      throw unprocessable(
        `Only pending or revision requested approvals can be ${targetStatus === "approved" ? "approved" : "rejected"}`,
      );
    }

    await beforeDecision?.(existing);
    const now = new Date();
    const updated = await writeApprovalChange(database, existing.companyId, async tx => {
      await notifyToolReviewChange(tx, existing.companyId);
      // Fork: validation and attribution hooks run inside the decision transaction after its approval lock.
      await hooks?.beforeWrite?.(tx as unknown as Db, existing);
      const row = await tx.update(approvals)
      .set({
        status: targetStatus,
        ...approvalDeciderColumns(decidedBy),
        decisionNote: decisionNote ?? null,
        decidedAt: now,
        updatedAt: now,
      })
      .where(scoped(and(eq(approvals.id, id), inArray(approvals.status, resolvableStatuses))!))
      .returning()
      .then((rows) => rows[0] ?? null);
      if (row) await hooks?.afterWrite?.(tx as unknown as Db, row);
      return row;
    }, { approvalId: id });

    if (updated) {
      return { approval: updated, applied: true };
    }

    const latest = await getExistingApproval(id, database, companyId);
    if (latest.status === targetStatus) {
      return { approval: latest, applied: false };
    }

    throw unprocessable(
      `Only pending or revision requested approvals can be ${targetStatus === "approved" ? "approved" : "rejected"}`,
    );
  }

  return { getExistingApproval, resolveApproval };
}
