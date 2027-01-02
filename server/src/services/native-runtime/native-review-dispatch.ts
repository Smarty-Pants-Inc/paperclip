import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { stampReadTrackedRun } from "../managed-ai-session-personal-use.js";
import { withExternalAdmissionGuard, assertNoExternalOverlap } from "../../modules/external-agents/index.js";
import { agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import type { PgUpdateSetSource } from "drizzle-orm/pg-core";
import { assertAgentLocalRunSlotFree, assertServerRunSlotFree } from "../heartbeat/run-slot-admission.js";
import { claimNativeReviewExecutionLock, readNativeReviewAssignmentContext } from "./native-review-participant.js";

/** The run, wake, and issue lock form one reviewer admission claim. */
export async function claimQueuedNativeReviewRun(db: Db, input: {
  run: typeof heartbeatRuns.$inferSelect;
  agentNameKey: string | null;
  claimedAt: Date;
  claimValues: PgUpdateSetSource<typeof heartbeatRuns>;
  /** Fork: is told which kind of place the review takes (assertServerRunSlotFree). */
  takesPlace?: (place: { guaranteed: boolean }) => void;
}): Promise<typeof heartbeatRuns.$inferSelect | null> {
  const context = input.run.contextSnapshot as Record<string, unknown> | null;
  const issueId = context?.issueId;
  if (typeof issueId !== "string" || !readNativeReviewAssignmentContext(context)) return null;
  return db.transaction(async (tx) => {
    // Match the queue editor's lock order: issue, wake, then run.
    const [issue] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.id, issueId), eq(issues.companyId, input.run.companyId),
    )).for("update");
    if (!issue) return null;
    if (input.run.wakeupRequestId) {
      const [wake] = await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, input.run.wakeupRequestId),
        eq(agentWakeupRequests.companyId, input.run.companyId),
        eq(agentWakeupRequests.agentId, input.run.agentId),
      )).for("update");
      if (!wake || wake.status !== "queued" || wake.runId !== input.run.id) return null;
    }
    const [run] = await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.run.id), eq(heartbeatRuns.companyId, input.run.companyId),
      eq(heartbeatRuns.agentId, input.run.agentId),
    )).for("update");
    if (!run || run.status !== "queued" || run.wakeupRequestId !== input.run.wakeupRequestId) return null;
    if ((run.contextSnapshot as Record<string, unknown> | null)?.issueId !== issueId) return null;
    const agentSlot = await withExternalAdmissionGuard(tx, run.companyId, run.agentId, async () => {
      await assertNoExternalOverlap(tx, run.companyId, run.agentId);
      // Review validation below also rejects a missing agent.
      return assertAgentLocalRunSlotFree(tx, run);
    });
    const locked = await claimNativeReviewExecutionLock(tx as unknown as Db, {
      companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id,
      contextSnapshot: context, agentNameKey: input.agentNameKey, claimedAt: input.claimedAt,
      // Server lock after the review's reads and before its issue write, the order of an
      // ordinary claim. A refusal throws and unwinds the whole claim.
      // It is asked in any case: inside an optional call it would be skipped when nobody wants to know the place.
      beforeIssueWrite: async claimTx => {
        const place = await assertServerRunSlotFree(claimTx, run, agentSlot?.checkModels);
        input.takesPlace?.(place);
      },
    });
    if (!locked) return null;
    await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId });
    const [claimed] = await tx.update(heartbeatRuns).set({
      ...input.claimValues, status: "running", startedAt: run.startedAt ?? input.claimedAt,
      updatedAt: input.claimedAt,
    }).where(eq(heartbeatRuns.id, run.id)).returning();
    // Ours: the first claim's read-tracking stamp, in this claim's transaction, from the locked row.
    if (claimed && !run.startedAt) await stampReadTrackedRun(tx as unknown as Db, { companyId: run.companyId, runId: run.id });
    if (run.wakeupRequestId) await tx.update(agentWakeupRequests).set({
      status: "claimed", claimedAt: input.claimedAt, updatedAt: input.claimedAt,
    }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
    return claimed ?? null;
  });
}
