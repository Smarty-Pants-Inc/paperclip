import { notifyToolReviewChange } from "../services/tool-review-work-notifications.js";
import { writeApprovalChange } from "../services/approval-work-notifications.js";
import { and, eq, inArray } from "drizzle-orm";
import { approvals, issueApprovals, type Db } from "@paperclipai/db";
import { expediteFreshContinuationPendingDecisionCheck } from "../services/fresh-continuation-decision-expedite.js";
import { notFound, unprocessable } from "../errors.js";

export const resolvableApprovalStatuses = ["pending", "revision_requested"];

// Fork: hooks let a delegated approval decision validate its grant and write attribution in the decision transaction.
export type ApprovalResolutionHooks = {
  beforeWrite?: (database: Db, approval: typeof approvals.$inferSelect) => Promise<void>;
  afterWrite?: (database: Db, approval: typeof approvals.$inferSelect) => Promise<void>;
};

export function approvalResolutionRecords(db: Db) {
  const canResolveStatuses = new Set(resolvableApprovalStatuses);
  const resolvableStatuses = resolvableApprovalStatuses;
  type ApprovalRecord = typeof approvals.$inferSelect;
  type ResolutionResult = { approval: ApprovalRecord; applied: boolean };
  async function getExistingApproval(id: string, database: Db = db) {
    const existing = await database
      .select()
      .from(approvals)
      .where(eq(approvals.id, id))
      .then((rows) => rows[0] ?? null);
    if (!existing) throw notFound("Approval not found");
    return existing;
  }

  async function resolveApproval(
    id: string,
    targetStatus: "approved" | "rejected",
    decidedByUserId: string,
    decisionNote: string | null | undefined,
    database: Db = db,
    beforeDecision?: (approval: ApprovalRecord) => Promise<void>,
    hooks?: ApprovalResolutionHooks,
  ): Promise<ResolutionResult> {
    // A decision preflight must see the exact proposal that will be resolved in this transaction.
    if (beforeDecision) await database.select({ id: approvals.id }).from(approvals).where(eq(approvals.id, id)).for("update");
    const existing = await getExistingApproval(id, database);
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
        decidedByUserId,
        decisionNote: decisionNote ?? null,
        decidedAt: now,
        updatedAt: now,
      })
      .where(and(eq(approvals.id, id), inArray(approvals.status, resolvableStatuses)))
      .returning()
      .then((rows) => rows[0] ?? null);
      if (row) {
        await hooks?.afterWrite?.(tx as unknown as Db, row);
        if (targetStatus === "approved" || targetStatus === "rejected") {
          const linked = await tx.select({ issueId: issueApprovals.issueId }).from(issueApprovals).where(and(
            eq(issueApprovals.companyId, row.companyId), eq(issueApprovals.approvalId, row.id)));
          for (const { issueId } of linked) await expediteFreshContinuationPendingDecisionCheck(tx as unknown as Db, {
            companyId: row.companyId, issueId, reason: "approval_pending" });
        }
      }
      return row;
    }, { approvalId: id });

    if (updated) {
      return { approval: updated, applied: true };
    }

    const latest = await getExistingApproval(id, database);
    if (latest.status === targetStatus) {
      return { approval: latest, applied: false };
    }

    throw unprocessable(
      `Only pending or revision requested approvals can be ${targetStatus === "approved" ? "approved" : "rejected"}`,
    );
  }

  return { getExistingApproval, resolveApproval };
}
