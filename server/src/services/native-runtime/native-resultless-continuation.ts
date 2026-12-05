import { and, desc, eq, isNotNull, isNull, lte, ne, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { NativeProviderSideEffectPendingError } from "../../vendor/paperclip-runner/index.js";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";

/** Missing history is also a no-replay fence: without it a fresh provider could
 * repeat completed work. Keep the existing permanent reconciliation outcome. */
export class NativeResultlessContinuationError extends NativeProviderSideEffectPendingError {
  constructor(reason: string) {
    super(`resultless_continuation:${reason}`);
    this.name = "NativeResultlessContinuationError";
  }
}

/** Select conversation HISTORY, never an older execution checkpoint. The caller
 * retains the newest progress barrier and starts a new normalized session. */
export async function prepareNativeResultlessContinuation(db: Db, input: {
  companyId: string; agentId: string; issueId: string; currentRunId: string; before: Date;
  previous: { id: string; status: string; nativeSessionId: string | null; createdAt: Date };
  handoff: Omit<Parameters<typeof buildNativeSessionHandoff>[0], "db" | "companyId" | "agentId" | "issueId" | "before" | "mode" | "committedSession">;
}): Promise<((maxBytes?: number) => Promise<string>) | null> {
  const { previous } = input;
  // A succeeded predecessor may still be committing; preserve its existing
  // checkpoint-inheritance path rather than treating it as failed preparation.
  if (previous.status === "succeeded") return null;
  const [owner] = await db.select({ phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    recoveryState: nativeRunFinalizations.recoveryState, leaseOwner: nativeRunFinalizations.leaseOwner,
    resultBound: sql<boolean>`exists (select 1 from ${nativeRunResults} where ${nativeRunResults.id} = ${nativeRunFinalizations.resultId}
      and ${nativeRunResults.companyId} = ${input.companyId} and ${nativeRunResults.issueId} = ${input.issueId}
      and ${nativeRunResults.runId} = ${previous.id})` }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, previous.id)));
  // No retained-owner record is a different legacy/admission case; leave its
  // original binding/reconciliation guard in charge, rather than invent a receipt.
  if (!owner) return null;
  // An unsuccessful run still needs a committed-result check; status alone
  // cannot authorize fresh history. Do not race a live finalization owner.
  if (owner?.phase === "committed" && owner.resultId !== null && owner.resultBound && owner.recoveryState === null) return null;
  if (owner?.leaseOwner || !previous.nativeSessionId)
    throw new NativeResultlessContinuationError("source_not_settled");
  const scope = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, previous.nativeSessionId));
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
  if (!committed) throw new NativeResultlessContinuationError("committed_conversation_missing");
  // Fail closed for work after the committed conversation. A terminal row alone
  // cannot prove a tool did not run. This conservative form only crosses failed
  // preparations, not a dispatched provider turn, even if its result is absent.
  const gap = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status,
    leaseOwner: nativeRunFinalizations.leaseOwner,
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
    .where(and(scope, ne(heartbeatRuns.id, input.currentRunId), lte(heartbeatRuns.createdAt, runCreatedAt(input.currentRunId)),
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${runCreatedAt(committed.id)}, ${committed.id}::uuid)`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(33);
  if (!gap.some(run => run.id === previous.id) || gap.length > 32 || gap.some(run => run.work || run.leaseOwner ||
    !["failed", "cancelled", "interrupted", "timed_out", "succeeded"].includes(run.status)))
    throw new NativeResultlessContinuationError("uncommitted_provider_work_requires_reconciliation");
  const load = async (maxBytes?: number) => {
    const history = await buildNativeSessionHandoff({ ...input.handoff, db, companyId: input.companyId,
      agentId: input.agentId, issueId: input.issueId, before: input.before, mode: "whole", maxBytes,
      committedSession: { sessionId: previous.nativeSessionId!, lastRunId: committed.id } });
    if (!history) throw new NativeResultlessContinuationError("committed_conversation_unavailable");
    return history;
  };
  // Prove coverage before persisting a fresh runtime identity. The dispatch-time
  // load rechecks authorization, boundaries and the actual remaining byte room.
  await load();
  return load;
}
