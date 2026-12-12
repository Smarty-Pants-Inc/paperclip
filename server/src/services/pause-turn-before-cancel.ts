import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { AGENT_LIFECYCLE_STOP_REASON, AGENT_PAUSE_STOP_REASON } from "./governance-pause-stop.js";
import { nativeReviewRepairIntentSql, notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { isPersonOwnWakeSql } from "./person-own-wake.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";
import { readActiveNativeTurn } from "./native-runtime/native-command-delivery.js";
import { interruptNativeTurn } from "./native-runtime/native-session-executor.js";
import { processMayOwnRuns } from "./server-process-role.js";

// The lifecycle worker revisits a nonterminal run. End this grace period before
// the finalizer's first retry.
const ACCEPTED_RESULT_FINISH_MS = 30_000;
const PAUSE_TURN_INTERRUPT_MS = 10_000;

export async function deferManualPauseForAcceptedResult(db: Db, runId: string, reason: string): Promise<boolean> {
  if (reason !== AGENT_PAUSE_STOP_REASON && reason !== AGENT_LIFECYCLE_STOP_REASON) return false;
  const [row] = await db.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(eq(heartbeatRuns.id, runId));
  if (!row || row.run.status !== "running" || row.run.runtimeMode !== "native" ||
      parseObject(parseObject(row.run.runnerProfileJson?.nativeExecutionInput).provider).kind !== "pi_rpc" ||
      row.agent.lifecycleState !== "pausing") return false;
  // pauseCause survives Resume removing the holds while the pause is stopping.
  // Current holds also fence a budget/company hold added after that snapshot.
  const cause = row.agent.lifecycleOperation?.pauseCause;
  if (cause?.holds.length !== 1 || cause.holds[0] !== "manual" || cause.companyPauseReason !== null ||
      row.agent.lifecycleHolds.some(hold => hold !== "manual")) return false;
  const scope = and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, row.run.companyId));
  // Let a result accepted under 30 s ago finish, using its recorded acceptance time.
  const accepted = sql`coalesce(${nativeRunResults.createdAt}, (select min(${heartbeatRunEvents.createdAt})
    from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
    and ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.eventType} = 'run.result.accepted'))`;
  const finishing = async () => {
    const [current] = await db.select({ status: heartbeatRuns.status, resultId: nativeRunFinalizations.resultId,
      phase: nativeRunFinalizations.phase,
      ageMs: sql<number | null>`(extract(epoch from (now() - ${accepted})) * 1000)::float8` }).from(heartbeatRuns)
      .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
      .leftJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.companyId, heartbeatRuns.companyId))).where(scope);
    return current?.status === "running" && !!current.resultId && current.phase !== "committed" &&
      current.phase !== "terminal_failure" && current.ageMs !== null && current.ageMs < ACCEPTED_RESULT_FINISH_MS;
  };
  const mark = sql`${heartbeatRuns.resultJson}->'pauseTurnStop'`;
  const clearMark = (saved: unknown, onlyAfterGrace: boolean) => db.update(heartbeatRuns).set({
    resultJson: sql`${heartbeatRuns.resultJson} - 'pauseTurnStop'`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${mark} = ${JSON.stringify(saved)}::jsonb`, onlyAfterGrace
    ? sql`now() - (${mark}->>'requestedAt')::timestamptz >= ${`${PAUSE_TURN_INTERRUPT_MS} milliseconds`}::interval` : undefined))
    .returning({ id: heartbeatRuns.id });
  if (await finishing()) return true;
  const saved = row.run.resultJson?.pauseTurnStop;
  if (saved) return (await clearMark(saved, true)).length === 0;
  if (!processMayOwnRuns()) return Boolean(await readActiveNativeTurn(db, row.run.companyId, runId));
  const [claimed] = await db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      jsonb_build_object('pauseTurnStop', jsonb_build_object('requestedAt', now()))`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${mark} is null`,
    sql`not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
      and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} and ${nativeRunFinalizations.resultId} is not null)`))
    .returning({ mark: sql<unknown>`${heartbeatRuns.resultJson}->'pauseTurnStop'` });
  if (!claimed) {
    const [current] = await db.select({ marked: sql<boolean>`${mark} is not null` }).from(heartbeatRuns).where(scope);
    return current?.marked === true;
  }
  const outcome = await interruptNativeTurn({ runId, reason: "person_stop", timeoutMs: PAUSE_TURN_INTERRUPT_MS }).catch(() => null);
  if (outcome && outcome !== "no_turn") return true;
  if ((await clearMark(claimed.mark, false)).length === 0) return true;
  return finishing();
}

/**
 * The wake's agent is stopping for an ordinary company pause: the cause saved when the pause
 * started is the company hold alone, with no budget reason, and no other hold has been added
 * since (a resume that already lifted it leaves none). A budget, manual or archive pause, a
 * termination and a person's Stop keep upstream's cancellation.
 */
const ordinaryCompanyPauseSql = sql`exists (select 1 from ${agents} where ${agents.id} = ${agentWakeupRequests.agentId}
  and ${agents.companyId} = ${agentWakeupRequests.companyId} and ${agents.lifecycleState} = 'pausing'
  and ${agents.lifecycleOperation}->'pauseCause'->'holds' = '["company_paused"]'::jsonb
  and ${agents.lifecycleOperation}->'pauseCause'->>'companyPauseReason' is null
  and coalesce(${agents.lifecycleHolds}, '[]'::jsonb) <@ '["company_paused"]'::jsonb)`;

/** A person's own comment, saved without a run, that names its comment and the context its admission replays. */
const personSavedCommentSql = and(
  eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
  isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
    requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, payload: sql`${agentWakeupRequests.payload}`,
    idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` }),
  // A chat's inbound receipt resumes through its own live authorization; an Interrupt's queue through its own resume.
  sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
  sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
  sql`jsonb_typeof(${agentWakeupRequests.payload}->'_paperclipWakeContext') = 'object'`,
  sql`coalesce(${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'wakeCommentId', ${agentWakeupRequests.payload}->>'commentId') is not null`,
)!;

/**
 * An ordinary company pause is temporary, and an accepted message is not a terminal outcome
 * (work-intent-outbox.ts). A person's comment saved behind the run this pause stops, or behind a
 * hold of its own, can lose its release to the pause: the release drain never promotes work behind
 * an acknowledged pause stop, and a hold's one release that fires while the company is paused is
 * refused without a receipt. In the stop's transaction the comment gets the receipt a message
 * refused by the paused company gets, in place: same wake, actor and comments, with the wait it
 * had kept as `heldWait`. The stop keeps it, and the lifted pause admits it once through normal
 * admission, which applies any hold still in force.
 */
export async function saveCompanyPauseMessages(tx: Db, agentIds: string[]) {
  if (agentIds.length === 0) return 0;
  const owed = and(inArray(agentWakeupRequests.agentId, agentIds), personSavedCommentSql, ordinaryCompanyPauseSql,
    sql`coalesce(${agentWakeupRequests.payload}->'executionWait'->>'trigger', '') <> 'pause_lifted'`,
    // The lifted pause sends only the task assignee's saved messages.
    sql`exists (select 1 from issues saved_issue where saved_issue.company_id = ${agentWakeupRequests.companyId}
      and saved_issue.id::text = ${agentWakeupRequests.payload}->>'issueId'
      and saved_issue.assignee_agent_id = ${agentWakeupRequests.agentId})`);
  const rows = await tx.select({ id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId })
    .from(agentWakeupRequests).where(owed).orderBy(asc(agentWakeupRequests.id)).for("update");
  if (rows.length === 0) return 0;
  for (const companyId of new Set(rows.map(row => row.companyId))) await notifyDeferredExecutionWork(tx, { companyId });
  const executionWait = deferredWorkIntentWait("company.inactive", "Company is not active. Your message is saved.",
    { status: "paused", savedAtPauseStop: true });
  const saved = await tx.update(agentWakeupRequests).set({
    payload: sql`${agentWakeupRequests.payload} || jsonb_build_object('executionWait', ${JSON.stringify(executionWait)}::jsonb
      || case when ${agentWakeupRequests.payload} ? 'executionWait'
        then jsonb_build_object('heldWait', ${agentWakeupRequests.payload}->'executionWait') else '{}'::jsonb end)`, updatedAt: new Date(),
  }).where(and(inArray(agentWakeupRequests.id, rows.map(row => row.id)), owed)).returning({ id: agentWakeupRequests.id });
  return saved.length;
}

/**
 * Kept by an ordinary company pause's stop: the canonical native review repair, which stays
 * queued on its own outbox behind the company pause gate (#1002), and a person's saved comment
 * that already waits on its own hold, whose release admits it under the gates then current.
 */
export const notKeptByCompanyPauseSql = sql`not (${ordinaryCompanyPauseSql} and (${nativeReviewRepairIntentSql}
  or (${personSavedCommentSql} and ${agentWakeupRequests.payload}->'executionWait' is not null)))`;
