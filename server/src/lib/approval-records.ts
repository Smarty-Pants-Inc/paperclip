import { notifyToolReviewChange } from "../services/tool-review-work-notifications.js";
import { writeApprovalChange } from "../services/approval-work-notifications.js";
import { and, eq, inArray } from "drizzle-orm";
import { approvals, type Db } from "@paperclipai/db";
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
    decidedBy: ApprovalDecider,
    decisionNote: string | null | undefined,
    database: Db = db,
    beforeDecision?: (approval: ApprovalRecord) => Promise<void>,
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
      return tx.update(approvals)
      .set({
        status: targetStatus,
        ...approvalDeciderColumns(decidedBy),
        decisionNote: decisionNote ?? null,
        decidedAt: now,
        updatedAt: now,
      })
      .where(and(eq(approvals.id, id), inArray(approvals.status, resolvableStatuses)))
      .returning()
      .then((rows) => rows[0] ?? null);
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
