import { writeApprovalChange } from "./approval-work-notifications.js";
import { and, desc, eq, inArray } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { approvals, issueApprovals, issues } from "@paperclipai/db";
import { notFound, unprocessable } from "../errors.js";
import { redactEventPayload } from "../redaction.js";
import { NO_OWNER_RECORD } from "./owner-answer-record.js";

interface LinkActor {
  agentId?: string | null;
  userId?: string | null;
}

export async function hasPendingLinkedApproval(db: Db, companyId: string, issueId: string) {
  const [approval] = await db.select({ id: approvals.id }).from(issueApprovals)
    .innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
    .where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issueId),
      eq(approvals.companyId, companyId), inArray(approvals.status, ["pending", "revision_requested"])))
    .limit(1);
  return Boolean(approval);
}

export function issueApprovalService(db: Db) {
  async function getIssueScope(issueId: string) {
    return db
      .select({
        id: issues.id,
        companyId: issues.companyId,
      })
      .from(issues)
      .where(eq(issues.id, issueId))
      .then((rows) => rows[0] ?? null);
  }

  async function getApprovalScope(approvalId: string) {
    return db
      .select({
        id: approvals.id,
        companyId: approvals.companyId,
      })
      .from(approvals)
      .where(eq(approvals.id, approvalId))
      .then((rows) => rows[0] ?? null);
  }

  async function assertIssueAndApprovalSameCompany(issueId: string, approvalId: string) {
    const [issue, approval] = await Promise.all([
      getIssueScope(issueId),
      getApprovalScope(approvalId),
    ]);
    if (!issue) throw notFound("Issue not found");
    if (!approval) throw notFound("Approval not found");

    if (issue.companyId !== approval.companyId) {
      throw unprocessable("Issue and approval must belong to the same company");
    }

    return { issue, approval };
  }

  /**
   * One link added to or taken from an approval that exists, under the approval's row lock. If a link really changed, the
   * record of whose approval it is ends with it, also when the change is taken back later (owner-answer-record.ts).
   */
  async function changeLinks(tx: Db, companyId: string, approvalId: string, change: () => Promise<Array<{ issueId: string }>>) {
    const approval = and(eq(approvals.companyId, companyId), eq(approvals.id, approvalId));
    await tx.select({ id: approvals.id }).from(approvals).where(approval).for("update");
    if ((await change()).length > 0) await tx.update(approvals).set(NO_OWNER_RECORD).where(approval);
  }

  return {
    listApprovalsForIssue: async (issueId: string) => {
      const [issue, result] = await Promise.all([
        getIssueScope(issueId),
        db
          .select({
            id: approvals.id,
            companyId: approvals.companyId,
            type: approvals.type,
            requestedByAgentId: approvals.requestedByAgentId,
            requestedByUserId: approvals.requestedByUserId,
            status: approvals.status,
            payload: approvals.payload,
            decisionNote: approvals.decisionNote,
            decidedByUserId: approvals.decidedByUserId,
            decidedAt: approvals.decidedAt,
            createdAt: approvals.createdAt,
            updatedAt: approvals.updatedAt,
          })
          .from(issueApprovals)
          .innerJoin(approvals, eq(issueApprovals.approvalId, approvals.id))
          .where(eq(issueApprovals.issueId, issueId))
          .orderBy(desc(issueApprovals.createdAt)),
      ]);
      if (!issue) throw notFound("Issue not found");

      return result.map((approval) => ({
        ...approval,
        payload: redactEventPayload(approval.payload) ?? {},
      }));
    },

    listIssuesForApproval: async (approvalId: string, options?: { companyId?: string }) => {
      const selectIssues = (companyId?: string) => db
        .select({
          id: issues.id,
          companyId: issues.companyId,
          projectId: issues.projectId,
          goalId: issues.goalId,
          parentId: issues.parentId,
          title: issues.title,
          description: issues.description,
          status: issues.status,
          priority: issues.priority,
          assigneeAgentId: issues.assigneeAgentId,
          createdByAgentId: issues.createdByAgentId,
          createdByUserId: issues.createdByUserId,
          issueNumber: issues.issueNumber,
          identifier: issues.identifier,
          requestDepth: issues.requestDepth,
          billingCode: issues.billingCode,
          startedAt: issues.startedAt,
          completedAt: issues.completedAt,
          cancelledAt: issues.cancelledAt,
          createdAt: issues.createdAt,
          updatedAt: issues.updatedAt,
        })
        .from(issueApprovals)
        .innerJoin(issues, eq(issueApprovals.issueId, issues.id))
        .where(
          companyId !== undefined
            ? and(
                eq(issueApprovals.approvalId, approvalId),
                eq(issueApprovals.companyId, companyId),
                eq(issues.companyId, companyId),
              )
            : eq(issueApprovals.approvalId, approvalId),
        )
        .orderBy(desc(issueApprovals.createdAt));

      if (options?.companyId !== undefined) {
        return selectIssues(options.companyId);
      }

      const [approval, linkedIssues] = await Promise.all([
        getApprovalScope(approvalId),
        selectIssues(),
      ]);
      if (!approval) throw notFound("Approval not found");

      return linkedIssues.filter((issue) => issue.companyId === approval.companyId);
    },

    link: async (issueId: string, approvalId: string, actor?: LinkActor) => {
      const { issue } = await assertIssueAndApprovalSameCompany(issueId, approvalId);

      await writeApprovalChange(db, issue.companyId, tx => changeLinks(tx, issue.companyId, approvalId, () => tx
        .insert(issueApprovals)
        .values({
          companyId: issue.companyId,
          issueId,
          approvalId,
          linkedByAgentId: actor?.agentId ?? null,
          linkedByUserId: actor?.userId ?? null,
        })
        .onConflictDoNothing()
        .returning({ issueId: issueApprovals.issueId })), { issueIds: [issueId] });

      return db
        .select()
        .from(issueApprovals)
        .where(and(eq(issueApprovals.issueId, issueId), eq(issueApprovals.approvalId, approvalId)))
        .then((rows) => rows[0] ?? null);
    },

    unlink: async (issueId: string, approvalId: string) => {
      const { issue } = await assertIssueAndApprovalSameCompany(issueId, approvalId);
      await writeApprovalChange(db, issue.companyId, tx => changeLinks(tx, issue.companyId, approvalId, () => tx
        .delete(issueApprovals)
        .where(and(eq(issueApprovals.companyId, issue.companyId), eq(issueApprovals.issueId, issueId), eq(issueApprovals.approvalId, approvalId)))
        .returning({ issueId: issueApprovals.issueId })), { issueIds: [issueId] });
    },

    linkManyForApproval: async (approvalId: string, issueIds: string[], actor?: LinkActor) => {
      if (issueIds.length === 0) return;

      const uniqueIssueIds = Array.from(new Set(issueIds));
      const [approval, rows] = await Promise.all([
        getApprovalScope(approvalId),
        db
          .select({
            id: issues.id,
            companyId: issues.companyId,
          })
          .from(issues)
          .where(inArray(issues.id, uniqueIssueIds)),
      ]);
      if (!approval) throw notFound("Approval not found");

      if (rows.length !== uniqueIssueIds.length) {
        throw notFound("One or more issues not found");
      }

      for (const row of rows) {
        if (row.companyId !== approval.companyId) {
          throw unprocessable("Issue and approval must belong to the same company");
        }
      }

      await writeApprovalChange(db, approval.companyId, tx => tx
        .insert(issueApprovals)
        .values(
          uniqueIssueIds.map((issueId) => ({
            companyId: approval.companyId,
            issueId,
            approvalId,
            linkedByAgentId: actor?.agentId ?? null,
            linkedByUserId: actor?.userId ?? null,
          })),
        )
        .onConflictDoNothing(), { issueIds: uniqueIssueIds });
    },
  };
}
