// Fork: a person's Stop while the server still owes the task a start after a crash (crash-start-owed.fork.ts). No run is live then.
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { returnQueuedStopInput, returnWakeComments } from "../person-stop-before-turn.js";
import { returnOthersInputOfStoppedFall } from "./crash-start-returned.fork.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

/** Ends that start for good and gives the person's own unread messages back to them, as a Stop of a run that is opening does. Another
 * person's message stays saved and goes its own way, also one that the fallen run carried itself. False when the server owes no start for this run. */
export async function stopCrashStart(db: Db, stopped: { id: string; companyId: string }, stop: { userId: string | null; pressedAt: string }): Promise<boolean> {
  const { userId, pressedAt } = stop, { companyId } = stopped;
  if (!userId) return false;
  return db.transaction(async tx => {
    const [named] = await tx.select({ issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, stopped.id)));
    if (!named?.issueId) return false;
    const issueId = named.issueId;
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    const now = new Date();
    const ended = await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "cancelled", resolvedAt: now, updatedAt: now,
      resolutionNote: "Stopped by a person.", evidence: sql`${issueRecoveryActions.evidence}
        || '{"continuationDelivery":"invalidated","continuationInvalidatedReason":"person_stop"}'::jsonb` })
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.kind, "active_run_watchdog"),
        eq(issueRecoveryActions.ownerType, "system"), sql`${issueRecoveryActions.evidence}->>'runId' = ${stopped.id}`,
        or(eq(issueRecoveryActions.status, "active"), and(eq(issueRecoveryActions.status, "resolved"),
          sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`)))).returning({ id: issueRecoveryActions.id });
    if (!ended.length) return false;
    const [run] = await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || jsonb_build_object('personStop', ${JSON.stringify({ requestedAt: pressedAt, userId })}::jsonb || coalesce(${heartbeatRuns.resultJson}->'personStop', '{}'::jsonb))` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, stopped.id))).returning();
    await returnQueuedStopInput(tx, { ...stopped, agentId: run!.agentId, issueId }, { userId, pressedAt });
    // The message this run itself was started with was never read either.
    const [current] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stopped.id));
    await returnWakeComments(tx as unknown as Db, current!, { userId, pressedAt });
    await returnOthersInputOfStoppedFall(tx as unknown as Db, { ...stopped, issueId }, ended[0]!.id, userId, now);
    await notifyChatInboundWakeNotices(tx, { companyId, issueId });
    await tx.update(agentWakeupRequests).set({ status: "cancelled", error: "Stopped by a person", finishedAt: now, updatedAt: now })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run!.agentId), isNull(agentWakeupRequests.runId),
        inArray(agentWakeupRequests.status, ["deferred_issue_execution"]), or(eq(agentWakeupRequests.reason, "task_retry"),
          // Their message from a connected chat that had come back. It was never in the input box, so it can't go back there.
          and(sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`, sql`${agentWakeupRequests.payload}->>'crashStartReturned' = ${stopped.id}`)),
        eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, userId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    return true;
  });
}
