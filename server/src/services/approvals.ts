import { notifyToolReviewChange } from "./tool-review-work-notifications.js";
import { writeApprovalChange } from "./approval-work-notifications.js";
import { approvalDeciderColumns, approvalResolutionRecords, resolvableApprovalStatuses as resolvableStatuses, type ApprovalDecider } from "../lib/approval-records.js";
import { notifyHireApproved } from "./hire-hook.js";

import { isDeepStrictEqual } from "node:util";
import { and, asc, eq, inArray, sql, type SQL } from "drizzle-orm";
import type { ItemTouch } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { approvalComments, approvals } from "@paperclipai/db";
import { conflict, unprocessable } from "../errors.js";
import { redactCurrentUserText } from "../log-redaction.js";
import { createAgentLifecycle } from "./agent-lifecycle.js";
import { withAccountingTransaction } from "./accounting-transaction.js";
import { prepareHireProposal } from "./hire-proposal.js";
import {
  assertCanResolveRecordReviewBoardApproval,
  syncRecordReviewFromBoardApproval,
} from "./coordination/reviews.js";

import { decisionPrioritizationService } from "./decision-prioritization.js";
import { approvalRecordedFor, endApprovalRecord, madeByPrimaryAgent, namesSameTasks } from "./owner-answer-record.js";
import { approvalFromPlainSite } from "./owner-primary-agent-answers.js";
import { sameTouches, touchesToSave } from "./item-mark.js";
import { instanceSettingsService } from "./instance-settings.js";

type OwnerDecisionHooks = {
  beforeDecision: (approval: typeof approvals.$inferSelect, database: Db) => Promise<void>;
  afterWrite: (database: Db, approval: typeof approvals.$inferSelect) => Promise<void>;
};

export function approvalRecords(db: Db) {
  const instanceSettings = instanceSettingsService(db);
  const { getExistingApproval, resolveApproval } = approvalResolutionRecords(db);

  function redactApprovalComment<T extends { body: string }>(comment: T, censorUsernameInLogs: boolean): T {
    return {
      ...comment,
      body: redactCurrentUserText(comment.body, { enabled: censorUsernameInLogs }),
    };
  }

  return {
    getExistingApproval, resolveApproval,
    list: (companyId: string, status?: string, readCondition?: SQL<boolean>) => {
      const conditions = [eq(approvals.companyId, companyId)];
      if (status) conditions.push(eq(approvals.status, status));
      if (readCondition) conditions.push(readCondition);
      return db.select().from(approvals).where(and(...conditions));
    },

    getById: (id: string) =>
      db
        .select()
        .from(approvals)
        .where(eq(approvals.id, id))
        .then((rows) => rows[0] ?? null),

    /** One approval by its id, read in the named company only: no row of another company is fetched. */
    getByIdInCompany: (companyId: string, id: string) =>
      db
        .select()
        .from(approvals)
        .where(and(eq(approvals.companyId, companyId), eq(approvals.id, id)))
        .then((rows) => rows[0] ?? null),

    findOpenHireApprovalForAgent: async (companyId: string, agentId: string) => {
      const rows = await db
        .select()
        .from(approvals)
        .where(
          and(
            eq(approvals.companyId, companyId),
            eq(approvals.type, "hire_agent"),
            inArray(approvals.status, resolvableStatuses),
            sql`${approvals.payload} ->> 'agentId' = ${agentId}`,
          ),
        );
      return rows[0] ?? null;
    },

    create: (companyId: string, data: Omit<typeof approvals.$inferInsert, "companyId">, source?: "submitted") => {
      const insert = (database: Db, payload = data.payload) => writeApprovalChange(database, companyId, tx => tx
        .insert(approvals).values({ ...data, companyId, payload }).returning().then(rows => rows[0]));
      if (data.type !== "hire_agent" || !source) return insert(db);
      return withAccountingTransaction(db, companyId, async tx => insert(tx,
        await prepareHireProposal(tx, companyId, data.payload)));
    },

    // Cancel an open (pending/revision_requested) approval without a board
    // decision — e.g. when its paired agent is terminated during duplicate
    // cleanup, or when a person withdraws it as out of date (PAP-749). It is
    // never an approval. Idempotent: a no-op (null) on already-resolved approvals.
    cancel: async (id: string, reason?: string | null, options: { cancelledByUserId?: string | null } = {}) => {
      const now = new Date();
      const [existing] = await db.select({ companyId: approvals.companyId }).from(approvals).where(eq(approvals.id, id));
      if (!existing) return null;
      const updated = await writeApprovalChange(db, existing.companyId, async tx => {
        await notifyToolReviewChange(tx, existing.companyId);
        return tx.update(approvals)
        .set({
          status: "cancelled",
          decisionNote: reason ?? null,
          ...(options.cancelledByUserId ? { decidedByUserId: options.cancelledByUserId } : {}),
          decidedByAgentId: null,
          decidedByRunId: null,
          decidedForUserId: null,
          decidedAt: now,
          updatedAt: now,
        })
        .where(and(eq(approvals.companyId, existing.companyId), eq(approvals.id, id), inArray(approvals.status, resolvableStatuses)))
        .returning()
        .then((rows) => rows[0] ?? null);
      }, { approvalId: id });
      return updated;
    },

    requestRevision: async (
      id: string,
      decider: ApprovalDecider,
      decisionNote?: string | null,
      options?: OwnerDecisionHooks & { companyId: string },
    ) => {
      if (typeof decider !== "string") {
        // A person's own primary agent: only on the first list (never a record review), checked again under the row lock.
        if (!options?.companyId) throw unprocessable("An agent's decision needs the approval's company");
        const { companyId, beforeDecision, afterWrite } = options;
        await getExistingApproval(id, db, companyId);
        return db.transaction(async tx => {
          const txDb = tx as unknown as Db;
          const [locked] = await tx.select().from(approvals)
            .where(and(eq(approvals.companyId, companyId), eq(approvals.id, id))).for("update");
          if (locked?.status !== "pending") throw unprocessable("Only pending approvals can request revision");
          if (!approvalFromPlainSite(locked)) throw unprocessable("This approval needs a person's own decision");
          await beforeDecision(locked, txDb);
          const now = new Date();
          return writeApprovalChange(txDb, locked.companyId, async database => {
            const [updated] = await database.update(approvals)
              .set({ status: "revision_requested", ...approvalDeciderColumns(decider), decisionNote: decisionNote ?? null,
                decidedAt: now, updatedAt: now })
              .where(and(eq(approvals.companyId, companyId), eq(approvals.id, id), eq(approvals.status, "pending")))
              .returning();
            if (!updated) throw unprocessable("Only pending approvals can request revision");
            await afterWrite(database, updated);
            return updated;
          }, { approvalId: id });
        });
      }
      const decidedByUserId = decider;
      const existing = await getExistingApproval(id);
      if (existing.status !== "pending") {
        throw unprocessable("Only pending approvals can request revision");
      }
      if (existing.payload?.kind === "record_requirement_review") {
        await assertCanResolveRecordReviewBoardApproval({
          db,
          approvalId: id,
          userId: decidedByUserId,
        });
      }

      const now = new Date();
      const updated = await writeApprovalChange(db, existing.companyId, tx => tx
        .update(approvals)
        .set({
          status: "revision_requested",
          ...approvalDeciderColumns(decidedByUserId),
          decisionNote: decisionNote ?? null,
          decidedAt: now,
          updatedAt: now,
        })
        .where(and(eq(approvals.companyId, existing.companyId), eq(approvals.id, id)))
        .returning()
        .then((rows) => rows[0]), { approvalId: id });
      if (existing.payload?.kind === "record_requirement_review") {
        await syncRecordReviewFromBoardApproval({
          db,
          approvalId: id,
          status: "revision_requested",
          userId: decidedByUserId,
          note: decisionNote ?? null,
        });
      }
      return updated;
    },

    resubmit: async (id: string, payload?: Record<string, unknown>, touches?: ItemTouch[]) => {
      const existing = await getExistingApproval(id);
      return withAccountingTransaction(db, existing.companyId, async tx => {
        const [locked] = await tx.select().from(approvals)
          .where(and(eq(approvals.companyId, existing.companyId), eq(approvals.id, id))).for("update");
        if (locked?.status !== "revision_requested") throw unprocessable("Only revision requested approvals can be resubmitted");
        const prepared = locked.type === "hire_agent"
          ? await prepareHireProposal(tx, locked.companyId, payload, locked.payload) : payload ?? locked.payload;
        // The mark is about the text. A changed text needs a new one, and has none without it, which reserves the approval. An
        // unchanged text keeps the mark it was asked with.
        const sameText = isDeepStrictEqual(prepared, locked.payload);
        if (sameText && touches && !sameTouches(locked.touches, touches)) {
          throw conflict("This approval's text is unchanged, so what it touches stays as it was asked", { code: "touches_unchanged_text" });
        }
        return writeApprovalChange(tx, locked.companyId, async database => {
          // Changing the named tasks or resubmitting as the person's primary agent ends the record for good.
          if (!namesSameTasks(locked.payload, prepared) || await madeByPrimaryAgent(database, locked.companyId,
            await approvalRecordedFor(database, locked.companyId, id), locked.requestedByAgentId)) await endApprovalRecord(database, locked.companyId, id);
          return database.update(approvals)
            .set({ status: "pending", payload: prepared, touches: sameText ? locked.touches : touchesToSave(touches),
              decisionNote: null, decidedByUserId: null, decidedByAgentId: null, decidedByRunId: null, decidedForUserId: null,
              decidedAt: null, updatedAt: new Date() })
            .where(and(eq(approvals.companyId, locked.companyId), eq(approvals.id, id), eq(approvals.status, "revision_requested")))
            .returning().then(rows => rows[0]);
        }, { approvalId: id });
      });
    },

    listComments: async (approvalId: string, options?: { companyId?: string }) => {
      const companyId = options?.companyId ?? (await getExistingApproval(approvalId)).companyId;
      const [{ censorUsernameInLogs }, comments] = await Promise.all([
        instanceSettings.getGeneral(),
        db
          .select()
          .from(approvalComments)
          .where(
            and(
              eq(approvalComments.approvalId, approvalId),
              eq(approvalComments.companyId, companyId),
            ),
          )
          .orderBy(asc(approvalComments.createdAt)),
      ]);
      return comments.map((comment) => redactApprovalComment(comment, censorUsernameInLogs));
    },

    addComment: async (
      approvalId: string,
      body: string,
      actor: { agentId?: string; userId?: string },
    ) => {
      const existing = await getExistingApproval(approvalId);
      const currentUserRedactionOptions = {
        enabled: (await instanceSettings.getGeneral()).censorUsernameInLogs,
      };
      const redactedBody = redactCurrentUserText(body, currentUserRedactionOptions);
      return db
        .insert(approvalComments)
        .values({
          companyId: existing.companyId,
          approvalId,
          authorAgentId: actor.agentId ?? null,
          authorUserId: actor.userId ?? null,
          body: redactedBody,
        })
        .returning()
        .then((rows) => redactApprovalComment(rows[0], currentUserRedactionOptions.enabled));
    },
  };
}

export function approvalService(db: Db) {
  const { getExistingApproval, resolveApproval, ...records } = approvalRecords(db);
  async function reconcileApprovedBuiltInAgent(companyId: string, payload: Record<string, unknown>, database: Db) {
    const sourceBuiltInAgentKey = typeof payload.sourceBuiltInAgentKey === "string" ? payload.sourceBuiltInAgentKey : null;
    if (!sourceBuiltInAgentKey) return;
    const { builtInAgentService } = await import("./built-in-agents.js");
    await builtInAgentService(database).ensure(companyId, sourceBuiltInAgentKey);
  }

  async function decideHire(target: string | { approvalId: string }, status: "approved" | "rejected", userId: string, note?: string | null) {
    const lifecycle = createAgentLifecycle(db);
    const result = await (status === "approved" ? lifecycle.approveHire : lifecycle.rejectHire)(target, userId, note);
    if (result?.hireApprovedAgentId && result.approval) {
      await reconcileApprovedBuiltInAgent(result.approval.companyId, result.approval.payload, db);
      void notifyHireApproved(db, { companyId: result.approval.companyId, agentId: result.hireApprovedAgentId,
        source: "approval", sourceId: result.approval.id, approvedAt: result.approval.decidedAt ?? new Date() }).catch(() => {});
    }
    return result;
  }

  /**
   * A person's own primary agent decides for them: only `request_board_approval` (not a record review) and
   * `approve_ceo_strategy`. `beforeDecision` runs the whole check again under the approval's row lock. It writes no
   * decider-behaviour row (as `decide` does for a person): that row would say the person clicked.
   */
  async function decideForPerson(
    companyId: string,
    id: string,
    status: "approved" | "rejected",
    decider: Exclude<ApprovalDecider, string>,
    note: string | null | undefined,
    { beforeDecision, afterWrite }: OwnerDecisionHooks,
  ) {
    // The company the route checked: every read, lock and write below names it.
    const approval = await getExistingApproval(id, db, companyId);
    if (!approvalFromPlainSite(approval)) throw unprocessable("This approval needs a person's own decision");
    return db.transaction(async tx => {
      const txDb = tx as unknown as Db;
      return resolveApproval(id, status, decider, note, txDb, locked => beforeDecision(locked, txDb), afterWrite, companyId);
    });
  }

  async function decide(id: string, status: "approved" | "rejected", userId: string, note?: string | null) {
    const approval = await getExistingApproval(id);
    if (approval.type === "hire_agent") {
      const result = await decideHire({ approvalId: id }, status, userId, note);
      if (result?.applied) {
        void decisionPrioritizationService(db)
          .recordBehaviorForCard({
            companyId: approval.companyId,
            userId,
            sourceKind: "approval",
            sourceId: id,
            action: "resolved",
          })
          .catch(() => {});
      }
      return { approval: result!.approval!, applied: result!.applied };
    }
    if (approval.payload?.kind === "record_requirement_review") {
      await assertCanResolveRecordReviewBoardApproval({
        db,
        approvalId: id,
        userId,
      });
    }
    const resolved = await resolveApproval(id, status, userId, note, db, undefined, undefined, approval.companyId);
    if (resolved.applied && approval.payload?.kind === "record_requirement_review") {
      await syncRecordReviewFromBoardApproval({
        db,
        approvalId: id,
        status,
        userId,
        note: note ?? null,
      });
    }
    if (resolved.applied) {
      void decisionPrioritizationService(db)
        .recordBehaviorForCard({
          companyId: approval.companyId,
          userId,
          sourceKind: "approval",
          sourceId: id,
          action: "resolved",
        })
        .catch(() => {});
    }
    return resolved;
  }
  return { ...records,
    approveHire: (agentId: string, userId: string, note?: string | null) => decideHire(agentId, "approved", userId, note),
    rejectHire: (agentId: string, userId: string, note?: string | null) => decideHire(agentId, "rejected", userId, note),
    approve: (id: string, userId: string, note?: string | null) => decide(id, "approved", userId, note),
    reject: (id: string, userId: string, note?: string | null) => decide(id, "rejected", userId, note),
    decideForPerson,
  };
}
