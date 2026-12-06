import { and, desc, eq, isNotNull, isNull, lte, ne, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { isGovernancePauseStop } from "../governance-pause-stop.js";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";
import { nativeRunHasNoProviderWork } from "./native-session-resume.js";

/** Select conversation HISTORY, never an older execution checkpoint. The caller
 * retains the newest progress barrier and starts a new normalized session. */
export async function prepareNativeResultlessContinuation(db: Db, input: {
  companyId: string; agentId: string; issueId: string; currentRunId: string; before: Date;
  previous: { id: string; status: string; errorCode: string | null; resultJson: Record<string, unknown> | null;
    nativeSessionId: string | null; createdAt: Date };
  skippedRunIds: string[];
  handoff: Omit<Parameters<typeof buildNativeSessionHandoff>[0], "db" | "companyId" | "agentId" | "issueId" | "before" | "mode" | "committedSession">;
}): Promise<((maxBytes?: number) => Promise<string>) | null> {
  const { previous } = input;
  // This is an optional escape from a clean pause, not general failed-run
  // recovery. A missing proof always leaves the original resume road in charge.
  if (previous.status !== "cancelled" ||
      (previous.errorCode !== "agent_paused" && !isGovernancePauseStop(previous))) return null;
  const [owner] = await db.select({ phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    recoveryState: nativeRunFinalizations.recoveryState, leaseOwner: nativeRunFinalizations.leaseOwner,
  }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, previous.id)));
  // No retained-owner record is a different legacy/admission case; leave its
  // original binding/reconciliation guard in charge, rather than invent a receipt.
  if (!owner) return null;
  // An accepted result, recovery state or live finalizer is not a resultless
  // pause. Do not substitute fresh history for its ordinary recovery path.
  if (owner.resultId !== null || owner.recoveryState !== null || owner.leaseOwner ||
      owner.phase !== "terminal_failure" || !previous.nativeSessionId) return null;
  const taskScope = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      nullif(${heartbeatRuns.contextSnapshot}->>'issueId', ''), nullif(${heartbeatRuns.contextSnapshot}->>'taskId', ''),
      nullif(${heartbeatRuns.contextSnapshot}->>'taskKey', '')) = ${input.issueId}`);
  const scope = and(taskScope, eq(heartbeatRuns.nativeIssueId, input.issueId),
    eq(heartbeatRuns.nativeSessionId, previous.nativeSessionId));
  // PostgreSQL timestamps retain sub-millisecond precision. Compare run
  // boundaries inside the database rather than converting them through Date.
  const runCreatedAt = (id: string) => sql`(select ${heartbeatRuns.createdAt} from ${heartbeatRuns}
    where ${heartbeatRuns.id} = ${id}::uuid)`;
  const [committed] = await db.select({ id: heartbeatRuns.id })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "committed"),
      isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.recoveryState), isNull(nativeRunFinalizations.leaseOwner)))
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.companyId, input.companyId), eq(nativeRunResults.issueId, input.issueId), eq(nativeRunResults.runId, heartbeatRuns.id)))
    .where(and(scope, lte(heartbeatRuns.createdAt, runCreatedAt(previous.id)), ne(heartbeatRuns.id, input.currentRunId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!committed) return null;
  // Work after the committed conversation disqualifies this optional path.
  // The original checkpoint/reconciliation road still owns such a barrier.
  const gap = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner, recoveryState: nativeRunFinalizations.recoveryState,
    work: sql<boolean>`exists (select 1 from ${heartbeatRunEvents}
      where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and (${heartbeatRunEvents.eventType} in ('turn.started', 'turn.completed', 'provider.event', 'provider.rpc_result')
          or ${heartbeatRunEvents.eventType} like 'item.%'))
      or exists (select 1 from ${toolInvocations} where ${toolInvocations.companyId} = ${heartbeatRuns.companyId}
        and ${toolInvocations.runId} = ${heartbeatRuns.id})
      or coalesce(${heartbeatRuns.resultJson}->'apiToolReceipts', '{}'::jsonb) <> '{}'::jsonb
      or coalesce(${heartbeatRuns.resultJson}#>'{executionRecovery,unconfirmedActions}', '[]'::jsonb) <> '[]'::jsonb
      or ${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'true'::jsonb
      or ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,activeTurnId}' is not null
      or coalesce(${heartbeatRuns.runnerProfileJson}#>'{sessionCheckpoint,pendingRuntimeRequests}', '[]'::jsonb) <> '[]'::jsonb`,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    eq(nativeRunFinalizations.issueId, input.issueId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(taskScope, ne(heartbeatRuns.id, input.currentRunId), lte(heartbeatRuns.createdAt, runCreatedAt(input.currentRunId)),
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${runCreatedAt(committed.id)}, ${committed.id}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(33);
  const skippedRunIds = new Set(input.skippedRunIds);
  if (!gap.some(run => run.id === previous.id) || gap.length > 32 || gap.some(run => run.work || run.leaseOwner ||
    (run.recoveryState && !(skippedRunIds.has(run.id) && run.recoveryState === "blocked")) ||
    !["failed", "cancelled", "interrupted", "timed_out", "succeeded"].includes(run.status)))
    return null;
  for (const id of skippedRunIds) {
    const refusal = gap.find(run => run.id === id);
    if (!refusal || refusal.phase !== "terminal_failure" || refusal.resultId !== null || refusal.leaseOwner ||
      !await nativeRunHasNoProviderWork(db, input, id, { allowDispatchHandoff: true, allowProcessStartup: true })) return null;
  }
  // Seal the complete, authorized history before changing runtime selection.
  // Re-running this optional proof after selection could fail a run that should
  // have taken the old road. The ordinary final prompt bound still checks the
  // sealed packet at dispatch; it must never be silently shortened.
  try {
    const history = await buildNativeSessionHandoff({ ...input.handoff, db, companyId: input.companyId,
      agentId: input.agentId, issueId: input.issueId, before: input.before, mode: "whole",
      committedSession: { sessionId: previous.nativeSessionId, lastRunId: committed.id } });
    return history ? async () => history : null;
  } catch {
    return null;
  }
}
