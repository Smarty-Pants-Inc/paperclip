import { and, eq, inArray, isNull, notExists, sql } from "drizzle-orm";
import { executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";

/**
 * Fork: whether an ended start fell before its controller ever claimed it. The executor claims a run in one transaction, which raises the
 * controller generation to at least one, before it opens, attaches or commands a Runner for it. A run that ended with attempt and
 * generation zero therefore had no Runner of its own and no turn, whether or not its box has confirmed a stop. A record of a process
 * that was asked for or seen contradicts that, and refuses.
 *
 * It says nothing about the task's folder: a set-up command runs before the claim. Whoever hands the folder on asks for the rows of
 * those commands as well (remote-workspace-unchanged-proof.ts).
 */
export async function startNeverClaimed(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<boolean> {
  const [row] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "failed"),
      eq(heartbeatRuns.errorCode, "native_continuation_requires_reconciliation"),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.attempt, 0), eq(nativeRunFinalizations.controllerGeneration, 0),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.decisionId),
      sql`not exists (select 1 from ${nativeRunnerCheckpoints} where ${nativeRunnerCheckpoints.companyId} = ${input.companyId}
        and ${nativeRunnerCheckpoints.runId} = ${input.runId})`,
      notExists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, input.runId), inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES])))))).limit(1);
  return Boolean(row);
}

/** Fork: whether each start after this one would be refused in the same way. The saved conversation is gone (unread-saved-conversation.fork.ts), or the
 * sandbox no longer has the state of its last Runner (runner-state-gone.fork.ts), or the turn before left no result, because its Runner ended in it. A save
 * that no new sandbox may open is refused after the claim. */
export function conversationRefusedForGood(start: { detail: Record<string, unknown> | null; error: string | null }): boolean {
  return start.detail?.savedConversationUnread === "lost" || start.detail?.runnerStateInSandbox === "gone"
    || start.error?.trim() === "native_controller_recovery_missing_evidence:retained_sandbox_binding";
}

/** Fork: the server gave this start's folder up, because something else may have written into it. The next start gets a new folder with the
 * last saved files. */
export async function startLostItsFolder(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<boolean> {
  const [row] = await db.select({ id: executionWorkspaces.id }).from(heartbeatRuns).innerJoin(executionWorkspaces, and(
    eq(executionWorkspaces.companyId, heartbeatRuns.companyId),
    sql`${executionWorkspaces.id}::text = ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,workspaceId}'`))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      sql`${executionWorkspaces.metadata}->'remoteWorkspaceAbandonedEpochs' @> ${JSON.stringify([{ runId: input.runId }])}::jsonb`)).limit(1);
  return Boolean(row);
}
