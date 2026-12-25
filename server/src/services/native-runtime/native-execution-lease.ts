import type { Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, livenessDb, nativeRunFinalizations } from "@paperclipai/db";
import { and, eq, gt, inArray, isNotNull, isNull, notExists, or, sql, type SQL } from "drizzle-orm";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { RESUME_PREPARATION_EXHAUSTED_KEY } from "../continuation-cause.js";
import { currentNativeControllerIdentity, type NativeControllerIdentity } from "./native-restart-recovery.js";
import { OPERATOR_ATTESTED_CONTROLLER_HOST } from "./native-controller-host-recovery.js";
import { NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "./native-runner-ownership.js";
import type { NativeExecutionBinding } from "./native-active-runs.js";
import { REMOTE_CONTROLLER_LEASE_MS } from "./native-runner-recovery-contract.js";
import { logger } from "../../middleware/logger.js";
import { recordMissedLeaseRenewal } from "../server-metrics.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { holdControllerInstanceForLeaseWrite } from "../controller-instance-lease.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { appendHeartbeatRunEvent, type AppendHeartbeatRunEventResult } from "../heartbeat-run-events.js";
import type { ReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { NATIVE_RESUME_PREPARATION_FAILED } from "./native-recovery-wait-codes.js";
import { dueWithinOwnerWaitBound, sameRunClaimOwnerWait } from "./same-run-resume-disposition.js";
import { waiterStopRecorded, waitingClaimEnds, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";

export const NATIVE_SESSION_EXECUTION_LEASE_TTL_MS = 20 * 60_000;
const NATIVE_SESSION_EXECUTION_LEASE_RENEW_INTERVAL_MS = 5 * 60_000;
const RENEWAL_STATEMENT_TIMEOUT_MS = 10_000;

/**
 * Takeover of a native execution lease is explicit, not inferred from expiry.
 *
 * A lease can lapse with its owner alive: a host sleep jumps the wall clock
 * (and the database clock) past `lease_expires_at` while this process's
 * monotonic timers barely move. Expiry then means only "nobody renewed", not
 * "the owner is gone". The same owner may take its own lapsed lease back when
 * no other actor has recorded anything on the row or run since.
 *
 * Every actor that acts on a lapsed executor lease while the run is still
 * running first writes one of the fields checked here, under the coordinator
 * row lock: restart recovery and takeover (`recovery_state`, `lease_owner`,
 * `controller_*`), the finalizer and cleanup (`lease_owner`), failure
 * settlement (`phase`, `failure_code`, `next_attempt_at`, run status), the
 * board's controller-stopped confirmation (`controller_host_hash`), another
 * server's orphan sweep (the run's ownership-unverified error code) and startup
 * cleanup (the run's `nativeStartupCleanup` marker). Exactly one side wins:
 * either that write commits first and the owner stays fenced out, or the
 * owner's lease is live again and those actors defer to it as before.
 *
 * Pre-result only: phase `observed` without an accepted result. After a result
 * is accepted, workspace finalization may act on a lapsed lease without such a
 * write, so a lapsed post-result lease is only ever relinquished, never renewed.
 * Local runs only: a remote runner is fenced by its own controller lease.
 *
 * Callers lock with `lockNativeExecutionLeaseForReacquire` first, so the run
 * row this reads is the latest committed version and stays so until commit.
 */
const OWN_RESTART_CLAIM_STATES: ReadonlyArray<readonly [disposition: string, recoveryState: string]> = [
  ["resume_dead_runner", "resuming_session"],
  ["reattach_existing_runner", "awaiting_runner_reattach"],
  ["bootstrap_incomplete", "bootstrap_incomplete"],
];

function nativeOwnRestartClaimUnchanged(): SQL {
  const last = sql`(${nativeRunFinalizations.recoveryHistory} -> -1)`;
  const pairs = sql.join(OWN_RESTART_CLAIM_STATES.map(([disposition, state]) =>
    sql`(${last} ->> 'disposition' = ${disposition} and ${nativeRunFinalizations.recoveryState} = ${state})`), sql` or `);
  return sql`(jsonb_typeof(${nativeRunFinalizations.recoveryHistory}) = 'array'
    and (${pairs})
    and ${last} ->> 'controllerGeneration' = ${nativeRunFinalizations.controllerGeneration}::text
    and ${last} ->> 'controllerBootId' = ${nativeRunFinalizations.controllerBootId}
    and ${nativeRunFinalizations.recoveryRequestId} is not distinct from (${last} ->> 'recoveryRequestId'))`;
}

function nativeExecutionLeaseUntouchedCondition(stage: "observed" | "accepted"): SQL {
  const coordinatorStage = stage === "observed"
    ? sql`${nativeRunFinalizations.phase} = 'observed' and ${nativeRunFinalizations.resultId} is null`
    : sql`${nativeRunFinalizations.phase} = 'workspace_finalizing' and ${nativeRunFinalizations.resultId} is not null`;
  return sql`(${coordinatorStage}
    and (
      (${nativeRunFinalizations.recoveryState} is null and ${nativeRunFinalizations.recoveryRequestId} is null)
      or ${nativeOwnRestartClaimUnchanged()}
    )
    and ${nativeRunFinalizations.failureCode} is null
    and ${nativeRunFinalizations.nextAttemptAt} is null
    and ${nativeRunFinalizations.controllerHostHash} is distinct from ${OPERATOR_ATTESTED_CONTROLLER_HOST}
    and exists (select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.id} = ${nativeRunFinalizations.runId}
        and ${heartbeatRuns.companyId} = ${nativeRunFinalizations.companyId}
        and ${heartbeatRuns.status} = 'running'
        and ${heartbeatRuns.errorCode} is distinct from ${NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE}
        and (${heartbeatRuns.resultJson} is null or ${heartbeatRuns.resultJson} -> 'nativeStartupCleanup' is null)))`;
}

/**
 * The executor's own lease is held: live, or (local runs only) lapsed and
 * untouched since, so the same owner takes it back in this statement. The
 * caller's WHERE must also match lease owner, attempt and controller identity;
 * `controllerGeneration` is required to take back a lapsed lease.
 */
export function nativeExecutionLeaseHeldCondition(input: {
  remote: boolean; controllerGeneration?: number; relinquishAccepted?: boolean;
}): SQL {
  const live = gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`);
  if (input.remote || input.controllerGeneration === undefined) return live;
  const untouched = input.relinquishAccepted
    ? or(nativeExecutionLeaseUntouchedCondition("observed"), nativeExecutionLeaseUntouchedCondition("accepted"))!
    : nativeExecutionLeaseUntouchedCondition("observed");
  return or(live, and(eq(nativeRunFinalizations.controllerGeneration, input.controllerGeneration), untouched))!;
}

/**
 * Lock order for `nativeExecutionLeaseHeldCondition`: the coordinator row, then,
 * only when its lease has lapsed, the run row (shared). The share lock waits for
 * any in-flight run write and holds the run until commit, so the next statement
 * reads the run's latest committed state. A live lease takes no extra lock.
 * Returns whether the lease was still live.
 */
export async function lockNativeExecutionLeaseForReacquire(tx: Pick<Db, "execute">, input: {
  runId: string; companyId: string; issueId: string;
  /**
   * Lock only a row the caller's UPDATE could match: this owner's, and with
   * `preResultOnly` one without an accepted result. A row it cannot match
   * stays unlocked, as the UPDATE alone would leave it.
   */
  leaseOwner?: string; preResultOnly?: boolean;
}): Promise<boolean> {
  const crossProcess = crossProcessWorkEnabled();
  // Across processes the clock is read only after the lock: a lease can lapse
  // during the wait, and the caller's take-back then reads the run.
  const rows = await tx.execute<{ live: boolean }>(sql`select ${crossProcess ? sql`true` : sql`coalesce(${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp(), false)`} as live
    from ${nativeRunFinalizations}
    where ${nativeRunFinalizations.runId} = ${input.runId}
      and ${nativeRunFinalizations.companyId} = ${input.companyId}
      and ${nativeRunFinalizations.issueId} = ${input.issueId}
      ${input.leaseOwner === undefined ? sql`` : sql`and ${nativeRunFinalizations.leaseOwner} = ${input.leaseOwner}`}
      ${input.preResultOnly ? sql`and ${nativeRunFinalizations.resultId} is null` : sql``}
    for update`);
  const row = (rows as unknown as Array<{ live: boolean }> | undefined)?.[0];
  if (!row) return false;
  if (row.live && !crossProcess) return true;
  await tx.execute(sql`select 1 from ${heartbeatRuns}
    where ${heartbeatRuns.id} = ${input.runId} and ${heartbeatRuns.companyId} = ${input.companyId}
    for share`);
  if (!crossProcess) return false;
  const lease = await tx.execute<{ live: boolean }>(sql`select coalesce(${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp(), false) as live
    from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${input.runId}
      and ${nativeRunFinalizations.companyId} = ${input.companyId}`);
  return (lease as unknown as Array<{ live: boolean }> | undefined)?.[0]?.live === true;
}

type OwnNativeRecoveryClaimInput = {
  companyId: string; runId: string; leaseOwner: string; controller?: NativeControllerIdentity;
};

async function ownNativeRecoveryClaimCondition(tx: Db, input: OwnNativeRecoveryClaimInput) {
  const [row] = await tx.select({ controllerGeneration: nativeRunFinalizations.controllerGeneration })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
      eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.leaseOwner, input.leaseOwner)));
  if (!row) return null;
  const controller = input.controller ?? await currentNativeControllerIdentity();
  return and(
    eq(nativeRunFinalizations.companyId, input.companyId),
    eq(nativeRunFinalizations.runId, input.runId),
    eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
    eq(nativeRunFinalizations.controllerBootId, controller.bootId),
    eq(nativeRunFinalizations.controllerPid, controller.pid),
    eq(nativeRunFinalizations.controllerProcessStartedAt, controller.processStartedAt),
    isNotNull(nativeRunFinalizations.recoveryState),
    nativeExecutionLeaseHeldCondition({ remote: false, controllerGeneration: row.controllerGeneration }),
    notExists(tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.runId),
      sql`${environmentLeases.provider} <> 'local'`))),
  )!;
}

export async function readOwnNativeRecoveryClaimLease(
  tx: Db, input: OwnNativeRecoveryClaimInput,
): Promise<"live" | "lapsed_own_claim" | "lost"> {
  const [row] = await tx.select({
    live: sql<boolean>`coalesce(${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp(), false)`,
  }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
    eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.leaseOwner, input.leaseOwner)));
  if (!row) return "lost";
  if (row.live) return "live";
  const condition = await ownNativeRecoveryClaimCondition(tx, input);
  if (!condition) return "lost";
  const [held] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(condition);
  return held ? "lapsed_own_claim" : "lost";
}

export async function extendOwnNativeRecoveryClaimInTransaction(tx: Db, input: OwnNativeRecoveryClaimInput): Promise<boolean> {
  const state = await readOwnNativeRecoveryClaimLease(tx, input);
  if (state === "live") return true;
  if (state === "lost") return false;
  const condition = await ownNativeRecoveryClaimCondition(tx, input);
  if (!condition) return false;
  // Several run controllers: a fenced boot takes nothing back (see holdControllerInstanceForLeaseWrite).
  if (crossProcessWorkEnabled()
    && !await holdControllerInstanceForLeaseWrite(tx, input.controller?.bootId ?? currentControllerBootId())) return false;
  const [held] = await tx.update(nativeRunFinalizations)
    .set({
      leaseExpiresAt: sql`clock_timestamp() + (${NATIVE_SESSION_EXECUTION_LEASE_TTL_MS} * interval '1 millisecond')`,
      updatedAt: sql`clock_timestamp()`,
    })
    .where(condition)
    .returning({ runId: nativeRunFinalizations.runId });
  return Boolean(held);
}

/** Preparation can perform provider I/O only under its current recovery claim. */
export async function assertNativeSessionPreparationAuthority(input: {
  db: Db; companyId: string; runId: string; leaseOwner: string | undefined;
  controllerGeneration?: number; providerAttempt?: number;
}) {
  if (!input.leaseOwner) throw new Error("native_session_lease_lost");
  const controller = await currentNativeControllerIdentity();
  const [owned] = await input.db.select({ runId: nativeRunFinalizations.runId })
    .from(nativeRunFinalizations).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.status, "running"),
      eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
      eq(nativeRunFinalizations.controllerBootId, controller.bootId), eq(nativeRunFinalizations.controllerPid, controller.pid),
      eq(nativeRunFinalizations.controllerProcessStartedAt, controller.processStartedAt),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
      ...(input.controllerGeneration === undefined ? [] : [eq(nativeRunFinalizations.controllerGeneration, input.controllerGeneration)]),
      ...(input.providerAttempt === undefined ? [] : [eq(nativeRunFinalizations.attempt, input.providerAttempt)]),
    )).limit(1);
  if (!owned) throw new Error("native_session_lease_lost");
}

export async function nativeRecoveryClaimRelinquished(input: {
  db: Db; companyId: string; runId: string; leaseOwner: string;
}): Promise<boolean> {
  const [row] = await input.db.select({
    status: heartbeatRuns.status, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner, recoveryState: nativeRunFinalizations.recoveryState,
    leaseLive: sql<boolean>`coalesce(${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp(), false)`,
    lastDisposition: sql<string | null>`${nativeRunFinalizations.recoveryHistory} -> -1 ->> 'disposition'`,
  }).from(nativeRunFinalizations).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  if (!row || row.status !== "running" || row.resultId) return false;
  if (row.leaseOwner !== null && row.leaseOwner !== input.leaseOwner) return true;
  return row.leaseOwner === input.leaseOwner && !row.leaseLive && row.recoveryState === "awaiting_runner_reattach"
    && row.lastDisposition === "restart_suspended";
}

/**
 * The run's controller is this process and its execution lease has lapsed
 * (or was released): the executor that held it detached because of that loss,
 * not because a shutdown or hot restart handed the run on.
 */
export async function ownNativeExecutionLeaseLapsed(db: Db, input: { companyId: string; id: string }): Promise<boolean> {
  const controller = await currentNativeControllerIdentity();
  const [row] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.id),
      eq(heartbeatRuns.status, "running"), isNull(nativeRunFinalizations.resultId),
      eq(nativeRunFinalizations.controllerBootId, controller.bootId), eq(nativeRunFinalizations.controllerPid, controller.pid),
      or(isNull(nativeRunFinalizations.leaseExpiresAt), sql`${nativeRunFinalizations.leaseExpiresAt} <= clock_timestamp()`)))
    .limit(1);
  return Boolean(row);
}

export async function releaseLapsedNativeRestartClaim(input: {
  db: Db; companyId: string; runId: string; leaseOwner: string; controllerGeneration: number; providerAttempt: number;
}): Promise<boolean> {
  const released = await input.db.update(nativeRunFinalizations)
    .set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: new Date() })
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
      eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
      eq(nativeRunFinalizations.controllerGeneration, input.controllerGeneration),
      eq(nativeRunFinalizations.attempt, input.providerAttempt),
      sql`${nativeRunFinalizations.leaseExpiresAt} <= clock_timestamp()`,
      sql`exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${nativeRunFinalizations.runId}
        and ${heartbeatRuns.companyId} = ${input.companyId} and ${heartbeatRuns.status} = 'running')`))
    .returning({ runId: nativeRunFinalizations.runId });
  return released.length > 0;
}

/** How often one run may be handed back to restart recovery after a failed re-attach preparation. */
export const REATTACH_PREPARATION_MAX_HAND_BACKS = 3;

export type ReattachPreparationHandBack =
  | { handedBack: true; count: number; event: AppendHeartbeatRunEventResult["row"] }
  | { handedBack: false; reason: "bound_reached" | "stop_requested" | "run_not_running" | "claim_moved"; count: number };

/**
 * A preparation failed under a live remote re-attach claim before the executor
 * was entered, so nothing has contacted or closed that run's Runner. Failing
 * the run there keeps its sandbox with the Runner alive and unowned. Release
 * exactly this claim instead and leave the coordinator `observed` and the run
 * `running`: the state restart recovery reads after a restart, so it re-attaches
 * the same run. Counted on the run and bounded; past the bound, after a Stop,
 * or when the claim, a result or the run's status moved, nothing is changed
 * and the caller fails the run as before. The reason event is mandatory in
 * this transaction: if it cannot be written, neither release nor count commits.
 */
export async function handBackFailedReattachPreparation(input: {
  db: Db; companyId: string; runId: string; leaseOwner: string; controllerGeneration: number; providerAttempt: number;
  failure: ReattachPreparationFailure; nextAttemptAt: Date; maxHandBacks?: number;
}): Promise<ReattachPreparationHandBack> {
  const maxHandBacks = input.maxHandBacks ?? REATTACH_PREPARATION_MAX_HAND_BACKS;
  return input.db.transaction(async tx => {
    const [coordinator] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId)))
      .for("update");
    const [run] = await tx.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId, contextSnapshot: heartbeatRuns.contextSnapshot,
      resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("update");
    const context = { ...(run?.contextSnapshot ?? {}) } as Record<string, unknown>;
    const count = typeof context.reattachPreparationHandBacks === "number" ? context.reattachPreparationHandBacks : 0;
    if (!coordinator || !run || run.status !== "running") return { handedBack: false, reason: "run_not_running", count };
    const result = (run.resultJson ?? {}) as Record<string, unknown>;
    // A Stop or cancellation belongs to its own recovery; never keep such a run alive here.
    if (result.cancellation != null || result.startupCancellation != null || result.nativeCancellation != null)
      return { handedBack: false, reason: "stop_requested", count };
    if (count >= maxHandBacks) return { handedBack: false, reason: "bound_reached", count };
    const released = await tx.update(nativeRunFinalizations)
      .set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: new Date() })
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
        eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
        eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
        eq(nativeRunFinalizations.controllerGeneration, input.controllerGeneration),
        eq(nativeRunFinalizations.attempt, input.providerAttempt)))
      .returning({ runId: nativeRunFinalizations.runId });
    if (released.length === 0) return { handedBack: false, reason: "claim_moved", count };
    // Use the shared sequenced writer on THIS transaction, with no catch.
    // Count in its sequence-reserving UPDATE: a second run UPDATE would recheck
    // foreign keys and can deadlock with an unrelated agent/issue row writer.
    // A rejected append rolls back both the claim release and the counter.
    const event = await appendHeartbeatRunEvent(tx as unknown as Db, {
      companyId: input.companyId, runId: input.runId, agentId: run.agentId,
      eventType: "lifecycle", stream: "system", level: "warn",
      message: "Preparation failed while re-attaching to this run's live Runner; the same run is handed back to restart recovery",
      payload: { retryReasonCode: "reattach_preparation_failed", handBack: count + 1,
        maxHandBacks, ...input.failure, nextAttemptAt: input.nextAttemptAt.toISOString() },
      runUpdate: { contextSnapshot: { ...context, reattachPreparationHandBacks: count + 1 } },
    });
    return { handedBack: true, count: count + 1, event: event.row };
  });
}

/** How often one run's same-run retry may be handed back after its preparation failed before provider work. */
export const RESUME_PREPARATION_MAX_HAND_BACKS = 3;
/** When a same-run retry handed back after a failed preparation is due again. */
export const RESUME_PREPARATION_RETRY_MS = 5_000;
/** When it is due at the latest while its failed attempt still retires the warm predecessor it reserved: past the
 * longest retirement wait (300 s for the predecessor's agent directory), so a controller that dies first still retries. */
export const RESUME_PREPARATION_RETIREMENT_BOUND_MS = 6 * 60_000;
/** The failure code of a same-run retry handed back after its preparation failed before provider work. */
export const RESUME_PREPARATION_FAILED = NATIVE_RESUME_PREPARATION_FAILED;

export type ResumePreparationHandBack =
  | { outcome: "handed_back"; count: number; event: AppendHeartbeatRunEventResult["row"];
      /** When the retry is due: never past the bound of an owner wait it carries. */ nextAttemptAt: Date }
  | { outcome: "released"; reason: "bound_reached" | "stop_requested"; count: number }
  /** Fork: a run that only waited is over. The attempt keeps its claim and ends it (waiterEnd). */
  | { outcome: "ends" }
  | { outcome: "preserve_workspace" }
  | { outcome: "not_owned" };

/**
 * A resume claim that has not started a provider session can retry preparation without
 * losing the conversation. An exact checkpoint retry takes the normal workspace failure path.
 * Hand an unstarted run back to its same-run retry: the
 * coordinator returns to `retryable_failure`, due at `nextAttemptAt`, with no lease, and the reason
 * event is written in the same transaction. Counted on the run and bounded; past the bound, or
 * after a Stop, only the lease is released, so the caller's ordinary failure settles the run.
 * Any other owner, a result, or a run that is no longer running is left unchanged (`not_owned`).
 */
export async function handBackFailedResumePreparation(input: {
  db: Db; companyId: string; runId: string; leaseOwner: string; attempt: number; failure: ReattachPreparationFailure; nextAttemptAt: Date;
  maxHandBacks?: number;
  refusedLogLines?: Record<string, unknown[]>;
  /** Fork: the failure in words, already masked, for a run that ends while it waits for its next try. */
  failureText?: string;
}): Promise<ResumePreparationHandBack> {
  const maxHandBacks = input.maxHandBacks ?? RESUME_PREPARATION_MAX_HAND_BACKS;
  return input.db.transaction(async tx => {
    // This hand-back can be the waiter's last. Take the task before its coordinator and run.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId), inArray(issues.id,
      tx.select({ id: nativeRunFinalizations.issueId }).from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId)))))).for("update");
    const [coordinator] = await tx.select().from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId)))
      .for("update");
    if (!coordinator) return { outcome: "not_owned" as const };
    const evidence = sameRunClaimOwnerWait(coordinator);
    if (evidence.providerSessionEstablished !== false ||
        (evidence.recoveryMode !== "bootstrap_retry" && evidence.recoveryMode !== "same_session_resume")) {
      return { outcome: "preserve_workspace" as const };
    }
    const [run] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("update");
    if (!run || run.status !== "running" || coordinator.phase !== "observed" || coordinator.resultId
      || coordinator.leaseOwner !== input.leaseOwner || coordinator.attempt !== input.attempt
      || !coordinator.leaseExpiresAt || coordinator.leaseExpiresAt.getTime() <= Date.now()) return { outcome: "not_owned" as const };
    // Runtime selection may have re-taken the predecessor's Runner process identity for this attempt. Every retry
    // path skips a run that carries a process identity, so a handed-back run must not keep one: an inherited
    // identity this attempt never started a process under is cleared, as the retained-owner wait does. A process
    // this attempt started itself may still run; that run is not handed back.
    const hasProcessIdentity = Boolean(run.processPid || run.processGroupId || run.processStartedAt);
    const inheritedProcessIdentity = hasProcessIdentity
      && typeof (run.runnerProfileJson as Record<string, unknown> | null)?.inheritedProcessIdentityRunId === "string"
      && !(await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
        isNull(heartbeatRunEvents.sourceEventId),
        inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES]))).limit(1)).length;
    if (hasProcessIdentity && !inheritedProcessIdentity) return { outcome: "not_owned" as const };
    const context = { ...(run.contextSnapshot ?? {}) } as Record<string, unknown>;
    const count = typeof context.resumePreparationHandBacks === "number" ? context.resumePreparationHandBacks : 0;
    const stopRequested = waiterStopRecorded(run);
    if (await waitingClaimEnds(tx, run, coordinator, count >= maxHandBacks, new Date())) return { outcome: "ends" as const };
    if (stopRequested || count >= maxHandBacks) {
      await tx.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: new Date() })
        .where(eq(nativeRunFinalizations.runId, input.runId));
      // Every try failed in preparation, before the dispatch gate: the run's failure is not about its session.
      if (!stopRequested) await tx.update(heartbeatRuns).set({ contextSnapshot: { ...context, [RESUME_PREPARATION_EXHAUSTED_KEY]: true } })
        .where(eq(heartbeatRuns.id, input.runId));
      return { outcome: "released" as const, reason: stopRequested ? "stop_requested" as const : "bound_reached" as const, count };
    }
    // A retry that waited on a named warm owner keeps that name and when it started waiting: the owner's checkpoint
    // fence admits this run as its successor only while it waits on that owner (or on none), and the wait keeps its
    // bound. The retry is never due past that bound.
    const waitingForOwner = evidence.waitingForOwner ?? null;
    const nextAttemptAt = dueWithinOwnerWaitBound(input.nextAttemptAt, evidence.waitingForOwner, WARM_OWNER_HANDOVER_TIMEOUT_MS);
    if (inheritedProcessIdentity) {
      await tx.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null, updatedAt: new Date() })
        .where(eq(heartbeatRuns.id, input.runId));
    }
    // Any controller's same-run retry sweep may take it when it is due.
    await notifyNativeFinalizationWork(tx, { companyId: input.companyId, issueId: coordinator.issueId, runId: input.runId });
    await tx.update(nativeRunFinalizations).set({
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null,
      nextAttemptAt, failureCode: RESUME_PREPARATION_FAILED,
      failureDetail: { originalFailureCode: RESUME_PREPARATION_FAILED,
        message: "Preparation failed on a same-run retry before any provider work; the same run is retried.",
        recoveryMode: evidence.recoveryMode, providerSessionEstablished: false, providerEventsExist: false,
        ...(waitingForOwner ? { waitingForOwner, ...(input.failureText ? { lastFailure: input.failureText } : {}) } : {}),
        resumePreparationFailure: { ...input.failure } },
      updatedAt: new Date(),
    }).where(eq(nativeRunFinalizations.runId, input.runId));
    const event = await appendHeartbeatRunEvent(tx as unknown as Db, {
      companyId: input.companyId, runId: input.runId, agentId: run.agentId,
      eventType: "lifecycle", stream: "system", level: "warn",
      message: "Preparation failed on a same-run retry before any provider work; the same run is retried",
      payload: { retryReasonCode: RESUME_PREPARATION_FAILED, handBack: count + 1, maxHandBacks, ...input.failure,
        nextAttemptAt: nextAttemptAt.toISOString() },
      // The run is locked. Keep previous attempts' lines through this claim's release.
      runUpdate: { contextSnapshot: { ...context, resumePreparationHandBacks: count + 1 },
        ...(input.refusedLogLines ? { resultJson: { ...run.resultJson,
          refusedLogLines: { ...parseObject(run.resultJson?.refusedLogLines), ...input.refusedLogLines } } } : {}) },
    });
    return { outcome: "handed_back" as const, count: count + 1, event: event.row, nextAttemptAt };
  });
}

/**
 * A handed-back retry whose failed attempt still held its warm predecessor's agent directory is first due only after
 * that predecessor's retirement can have ended; once the attempt confirms the retirement, it is due at `nextAttemptAt`.
 * Changes nothing when the retry was claimed, settled or is already due sooner.
 */
export async function dueHandedBackResumeAfterRetirement(db: Db, input: { companyId: string; runId: string; nextAttemptAt: Date }) {
  const due = await db.update(nativeRunFinalizations).set({ nextAttemptAt: input.nextAttemptAt, updatedAt: new Date() })
    .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.phase, "retryable_failure"), eq(nativeRunFinalizations.failureCode, RESUME_PREPARATION_FAILED),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId),
      gt(nativeRunFinalizations.nextAttemptAt, input.nextAttemptAt)))
    .returning({ runId: nativeRunFinalizations.runId });
  return due.length > 0;
}

/**
 * Preparation failed after a fresh claim and before any provider turn. Release
 * only this exact claim, so ordinary failure settlement can retain the source
 * as it does for failures before the claim. Any other owner or a result keeps it.
 */
export async function releaseUnstartedNativeExecutionClaim(input: {
  db: Db; runId: string; companyId: string; issueId: string; leaseOwner: string; attempt: number;
}): Promise<boolean> {
  const released = await input.db.update(nativeRunFinalizations)
    .set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: new Date() })
    .where(and(eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.companyId, input.companyId),
      eq(nativeRunFinalizations.issueId, input.issueId), eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
      eq(nativeRunFinalizations.attempt, input.attempt), eq(nativeRunFinalizations.phase, "observed"),
      isNull(nativeRunFinalizations.resultId)))
    .returning({ runId: nativeRunFinalizations.runId });
  return released.length > 0;
}

export async function renewNativeSessionExecutionLease(input: {
  db: Db;
  runId: string;
  companyId: string;
  issueId: string;
  leaseOwner: string;
  attempt: number;
  controller?: NativeControllerIdentity;
  leaseTtlMs?: number;
  /** Local runs only: lets this exact owner take back a lease that lapsed untouched (host sleep). */
  reacquire?: { controllerGeneration: number };
}, { statementTimeoutMs = RENEWAL_STATEMENT_TIMEOUT_MS } = {}): Promise<void> {
  await renewNativeSessionExecutionLeaseDeadline(input, { statementTimeoutMs });
}

async function renewNativeSessionExecutionLeaseDeadline(
  input: Parameters<typeof renewNativeSessionExecutionLease>[0],
  { statementTimeoutMs = RENEWAL_STATEMENT_TIMEOUT_MS } = {},
): Promise<number> {
  const controller =
    input.controller ?? (await currentNativeControllerIdentity());
  const leaseTtlMs = input.leaseTtlMs ?? NATIVE_SESSION_EXECUTION_LEASE_TTL_MS;
  if (
    !Number.isInteger(leaseTtlMs) ||
    leaseTtlMs < 1_000 ||
    leaseTtlMs > NATIVE_SESSION_EXECUTION_LEASE_TTL_MS
  ) {
    throw new Error("native_session_lease_ttl_invalid");
  }
  if (!Number.isSafeInteger(statementTimeoutMs) || statementTimeoutMs < 1 || statementTimeoutMs > RENEWAL_STATEMENT_TIMEOUT_MS) {
    throw new Error("native_session_renewal_timeout_invalid");
  }
  // Use the existing private pool; application queries must not consume the
  // remote controller's short renewal window. The timeout cancels actual SQL.
  let confirmedDeadline = 0;
  // Fork: why nothing was renewed, for the log line of a missed renewal.
  let refusal: RenewalRefusal = "expired";
  const [updated] = await livenessDb(input.db).transaction(async tx => {
    await tx.execute(sql`select set_config('statement_timeout', ${`${statementTimeoutMs}ms`}, true)`);
    const owner = and(
      eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.companyId, input.companyId),
      eq(nativeRunFinalizations.issueId, input.issueId),
      eq(nativeRunFinalizations.leaseOwner, input.leaseOwner),
      eq(nativeRunFinalizations.attempt, input.attempt),
      eq(nativeRunFinalizations.controllerBootId, controller.bootId),
      eq(nativeRunFinalizations.controllerPid, controller.pid),
      eq(nativeRunFinalizations.controllerProcessStartedAt, controller.processStartedAt),
    );
    // Check expiry after acquiring the row lock. An UPDATE alone can evaluate
    // its predicate before waiting and revive an owner that expired in the wait.
    const crossProcess = crossProcessWorkEnabled();
    if (crossProcess && !input.reacquire) {
      // A live-only extension changes no identity and never reads the run. Don't
      // wait for intake's KEY SHARE on the coordinator or its lock on the run.
      const [locked] = await tx.select({ id: nativeRunFinalizations.runId })
        .from(nativeRunFinalizations).where(owner).for("no key update");
      if (!locked) { refusal = "not_found"; return []; }
    } else {
      await lockNativeExecutionLeaseForReacquire(tx, input);
    }
    // Several run controllers: a boot that a sibling fenced renews nothing,
    // and a renewal keeps its boot from being fenced (holdControllerInstanceForLeaseWrite).
    if (crossProcess && !await holdControllerInstanceForLeaseWrite(tx, controller.bootId)) { refusal = "fenced"; return []; }
    // The database extends from UPDATE time. Exclude connection/lock waits,
    // but conservatively include UPDATE/commit response time without assuming
    // that this server's wall clock agrees with the database's clock.
    confirmedDeadline = performance.now() + leaseTtlMs;
    // No recovery signal: a renewal only moves the deadline later. Recovery
    // keeps its deadline at the earlier expiry and re-reads the row then, so a
    // lapsed lease is still found at its expiry (as for the legacy lease).
    return tx.update(nativeRunFinalizations)
      .set({
        leaseExpiresAt: sql`clock_timestamp() + (${leaseTtlMs} * interval '1 millisecond')`,
        updatedAt: sql`clock_timestamp()`,
      })
      .where(and(owner, nativeExecutionLeaseHeldCondition({ remote: !input.reacquire,
        controllerGeneration: input.reacquire?.controllerGeneration })))
      .returning({ runId: nativeRunFinalizations.runId });
  });
  if (!updated) throw new Error("native_session_lease_lost", { cause: refusal });
  return confirmedDeadline;
}

type RenewalInput = {
  db: Db; runId: string; companyId: string; issueId: string;
  leaseOwner: string; attempt: number; controller: NativeControllerIdentity;
  remote?: boolean;
  /** The claimed generation. Local runs then take back a lease that lapsed untouched (host sleep). */
  controllerGeneration?: number;
  confirmedDeadline?: number;
  onLost: () => Promise<unknown>;
};
export interface NativeExecutionLeaseRenewal { stop(): Promise<void>; remainingMs(): number; }

type RenewalState = {
  input: RenewalInput; references: number;
  pending: Promise<void>; busy: boolean; lost: Error | null;
  deadline: ReturnType<typeof setTimeout>; loss: Promise<unknown>;
  confirmedDeadline: number; adopt(confirmedDeadline: number): void;
  /** `performance.now()` at which the next renewal is due, and the cadence. */
  nextRenewAt: number; intervalMs: number; ttlMs: number;
  /** Renews alone (not in a shared batch) after its own renewal failed where others succeeded. */
  solo: boolean;
  /** Tries since the last renewal, and when the running one began (`performance.now()`). */
  tries: number; tryStartedAt: number;
  /** Settles one renewal attempt of `binding` from its batch outcome. */
  renew(outcome: BatchOutcome, binding: RenewalInput): Promise<RenewalResult>;
};
type RenewalResult = "renewed" | "failed" | "settled";

/** A cancelled statement or a deadlock says nothing about the lease; retry it. */
function retryableRenewalError(error: unknown) {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    // 40P01: taking back a lapsed lease locks the run after the coordinator;
    // a writer holding them in the other order can deadlock.
    const code = (cause as { code?: unknown }).code;
    if (code === "57014" || code === "40P01") return true;
  }
  return false;
}

/** Fork: why a renewal found nothing to extend. "expired" also covers a row that changed under this owner. */
type RenewalRefusal = "not_found" | "fenced" | "expired";

/** Fork: the reasons a missed renewal's line may name, by refusal or database code. An error's own words never get there. */
const MISSED_RENEWAL_REASONS = new Map<unknown, string>([
  ["not_found", "not_found"], ["fenced", "fenced"], ["expired", "expired"], ["57014", "cancelled"], ["40P01", "deadlock"],
]);

function missedRenewalReason(error: unknown): string {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    const reason = MISSED_RENEWAL_REASONS.get(typeof cause === "string" ? cause : (cause as { code?: unknown }).code);
    if (reason) return reason;
  }
  return "other";
}

// Preparation and execution share one renewal. Each caller releases its own
// reference; the final release drains any SQL already in flight.
const renewals = new WeakMap<Db, Map<string, RenewalState>>();

/**
 * Batched renewal (one shared schedule per database).
 *
 * Every lease of this process is renewed by one timer. When the first lease
 * comes due, all leases due within a quarter of their own interval are renewed
 * with it, so the leases of a process converge on one batch per interval. A
 * batch is one transaction of constant size per `RENEWAL_BATCH_MAX_ROWS` rows
 * (statement timeout, row locks, update), instead of one transaction per run.
 *
 * The batch keeps the single-run guarantees:
 * - It locks each coordinator row before it reads the expiry, as the single
 *   path does, so an owner whose lease expired while another writer held the
 *   row is never revived (the UPDATE alone could test a stale expiry).
 * - It extends only a row that this exact owner still holds: run, company,
 *   task, lease owner, attempt, controller boot id, pid and process start, and
 *   a live lease. A local lease that lapsed (host sleep) and a row that
 *   another writer has locked are not decided here: they renew alone through
 *   `renewNativeSessionExecutionLeaseDeadline`, which takes the run row lock
 *   for the lapsed case and waits for the busy row, exactly as before.
 * - The confirmed deadline is sampled after the locks and before the UPDATE.
 * - A run whose row was locked live and not extended fails with
 *   `native_session_lease_lost`, independently of the other runs.
 * Like the single path, a batch sends no recovery signal: a renewal only moves
 * a deadline later, and recovery re-reads the row at the deadline it holds.
 * A batch that is cancelled (statement timeout or deadlock) extends nothing,
 * and its runs retry after `RENEWAL_BATCH_RETRY_MS`. Any other batch failure,
 * also one thrown while the statement is built, may come from one bad row, so
 * each of its runs renews alone at once and only a bad row's own run can fail.
 * A run that fails alone while others in its batch renew keeps renewing
 * alone. During an outage every single renewal fails too; those runs return
 * to the batch at their next interval, not after a short retry.
 */
const RENEWAL_BATCH_MAX_ROWS = 200;
const RENEWAL_BATCH_RETRY_MS = 1_000;
/** A batch still running after this long no longer holds back the next one. */
const RENEWAL_BATCH_STALLED_MS = 15_000;

type BatchOutcome = { renewed: number } | { lost: RenewalRefusal } | { alone: true; skipped?: boolean } | { failed: unknown };

type BatchRow = { state: RenewalState; binding: RenewalInput };

async function renewNativeExecutionLeaseBatch(db: Db, rows: BatchRow[]): Promise<Map<RenewalState, BatchOutcome>> {
  const outcomes = new Map<RenewalState, BatchOutcome>();
  const values = (items: BatchRow[], withOwner: boolean) => sql.join(items.map(({ binding, state }) => withOwner
    ? sql`(${binding.runId}::uuid, ${binding.companyId}::uuid, ${binding.issueId}::uuid, ${binding.leaseOwner}::text, ${binding.attempt}::int,
      ${binding.controller.bootId}::text, ${binding.controller.pid}::int, ${binding.controller.processStartedAt.toISOString()}::timestamptz,
      ${state.ttlMs}::int)`
    : sql`(${binding.runId}::uuid, ${binding.companyId}::uuid, ${binding.issueId}::uuid, ${binding.leaseOwner}::text)`), sql`, `);
  await livenessDb(db).transaction(async tx => {
    await tx.execute(sql`select set_config('statement_timeout', ${`${RENEWAL_STATEMENT_TIMEOUT_MS}ms`}, true)`);
    // Lock first, then read the expiry from the locked row version. A row that
    // another writer holds is skipped and renews alone, so one busy run cannot
    // hold the whole batch until its statement timeout.
    const crossProcess = crossProcessWorkEnabled();
    const locked = await tx.execute<{ run_id: string; live: boolean }>(sql`
      with requested(run_id, company_id, issue_id, lease_owner) as (values ${values(rows, false)})
      select f.run_id::text as run_id, coalesce(f.lease_expires_at > clock_timestamp(), false) as live
      from ${nativeRunFinalizations} f
      join requested q on f.run_id = q.run_id and f.company_id = q.company_id
        and f.issue_id = q.issue_id and f.lease_owner = q.lease_owner
      order by f.run_id
      ${crossProcess ? sql`for no key update` : sql`for update`} of f skip locked`);
    const lockedRows = new Map<string, boolean>();
    for (const row of (locked as unknown as Array<{ run_id: string; live: boolean }> | undefined) ?? []) {
      lockedRows.set(row.run_id, row.live);
    }
    // Several run controllers: as on the single path, under the row locks.
    const fencedBoots = crossProcess
      ? await fencedLeaseBoots(tx, rows.filter(row => lockedRows.has(row.binding.runId))) : undefined;
    const sampledAt = performance.now();
    const live: BatchRow[] = [];
    for (const row of rows) {
      const isLive = lockedRows.get(row.binding.runId);
      // Not locked: missing, another owner's, or busy. The single path decides.
      if (isLive === undefined) outcomes.set(row.state, { alone: true, skipped: true });
      else if (fencedBoots?.has(row.binding.controller.bootId)) outcomes.set(row.state, { lost: "fenced" });
      else if (isLive) live.push(row);
      // A lapsed local lease may be taken back only under the run row lock.
      else outcomes.set(row.state, reacquires(row.binding) ? { alone: true } : { lost: "expired" });
    }
    if (live.length === 0) return;
    const renewed = await tx.execute<{ run_id: string }>(sql`
      with requested(run_id, company_id, issue_id, lease_owner, attempt, boot_id, pid, process_started_at, ttl_ms)
        as (values ${values(live, true)})
      update ${nativeRunFinalizations} f
      set lease_expires_at = clock_timestamp() + (q.ttl_ms * interval '1 millisecond'), updated_at = clock_timestamp()
      from requested q
      where f.run_id = q.run_id and f.company_id = q.company_id and f.issue_id = q.issue_id
        and f.lease_owner = q.lease_owner and f.attempt = q.attempt
        and f.controller_boot_id = q.boot_id and f.controller_pid = q.pid
        and f.controller_process_started_at = q.process_started_at
        and f.lease_expires_at > clock_timestamp()
      returning f.run_id::text as run_id`);
    const renewedIds = new Set(((renewed as unknown as Array<{ run_id: string }> | undefined) ?? []).map(row => row.run_id));
    for (const row of live) {
      outcomes.set(row.state, renewedIds.has(row.binding.runId) ? { renewed: sampledAt + row.state.ttlMs }
        // A local lease that lapsed between the lock and the update may still
        // be taken back; only the single path can decide that.
        : reacquires(row.binding) ? { alone: true } : { lost: "expired" });
    }
  });
  return outcomes;
}

/** The controller boots of `rows` that a sibling fenced; the others' leases are held against a fence. */
async function fencedLeaseBoots(tx: Pick<Db, "execute">, rows: BatchRow[]): Promise<Set<string>> {
  const fenced = new Set<string>();
  for (const bootId of new Set(rows.map(row => row.binding.controller.bootId))) {
    if (!await holdControllerInstanceForLeaseWrite(tx, bootId)) fenced.add(bootId);
  }
  return fenced;
}

function reacquires(binding: RenewalInput) {
  return !binding.remote && binding.controllerGeneration !== undefined;
}

type RenewalSchedule = { leases: Set<RenewalState>; timer?: ReturnType<typeof setTimeout>; flushing: number | null };
const schedules = new WeakMap<Db, RenewalSchedule>();

function renewalSchedule(db: Db): RenewalSchedule {
  let schedule = schedules.get(db);
  if (!schedule) schedules.set(db, schedule = { leases: new Set(), flushing: null });
  return schedule;
}

function scheduleRenewals(db: Db, schedule: RenewalSchedule) {
  clearTimeout(schedule.timer);
  schedule.timer = undefined;
  let at = Infinity;
  for (const state of schedule.leases) if (!state.busy && !state.lost) at = Math.min(at, state.nextRenewAt);
  if (at === Infinity) return;
  if (schedule.flushing !== null) at = Math.max(at, schedule.flushing + RENEWAL_BATCH_STALLED_MS);
  schedule.timer = setTimeout(() => runDueRenewals(db, schedule), Math.max(0, at - performance.now()));
  schedule.timer.unref?.();
}

function runDueRenewals(db: Db, schedule: RenewalSchedule) {
  schedule.timer = undefined;
  const now = performance.now();
  if (schedule.flushing !== null && now - schedule.flushing < RENEWAL_BATCH_STALLED_MS) {
    scheduleRenewals(db, schedule);
    return;
  }
  const due = [...schedule.leases].filter(state => !state.busy && !state.lost
    && state.nextRenewAt - state.intervalMs / 4 <= now);
  if (!due.some(state => state.nextRenewAt <= now)) { scheduleRenewals(db, schedule); return; }
  startRenewalBatches(db, schedule, due);
}

/**
 * Renews every lease of this process that is not renewing already, now, as one
 * batch, and resolves when each of them has settled. For tests and diagnostics;
 * the shared timer renews on its own.
 */
export async function renewNativeExecutionLeasesNow(db: Db): Promise<void> {
  const schedule = schedules.get(db);
  if (!schedule) return;
  const due = [...schedule.leases].filter(state => !state.busy && !state.lost);
  if (due.length === 0) return;
  startRenewalBatches(db, schedule, due);
  await Promise.all(due.map(state => state.pending));
}

function startRenewalBatches(db: Db, schedule: RenewalSchedule, due: RenewalState[]) {
  const now = performance.now();
  for (const state of due) {
    state.busy = true; state.nextRenewAt = now + state.intervalMs;
    state.tries += 1; state.tryStartedAt = now;
  }
  const flush = now;
  schedule.flushing = flush;
  const batches: Promise<unknown>[] = [];
  for (const state of due) if (state.solo) state.pending = state.renew({ alone: true }, state.input).then(() => undefined);
  const batched = due.filter(state => !state.solo);
  for (let offset = 0; offset < batched.length; offset += RENEWAL_BATCH_MAX_ROWS) {
    const rows = batched.slice(offset, offset + RENEWAL_BATCH_MAX_ROWS).map(state => ({ state, binding: state.input }));
    // An async function: an error while the statement is built rejects here too.
    const result = renewNativeExecutionLeaseBatch(db, rows).catch((error: unknown) => error);
    // Each run settles its own outcome (and any single renewal it needs);
    // stop() drains exactly that. The next batch waits only for this one.
    const settled = rows.map(row => result.then(outcomes => row.state.renew(outcomes instanceof Map
      ? outcomes.get(row.state) ?? { alone: true } : { failed: outcomes }, row.binding)));
    rows.forEach((row, index) => { row.state.pending = settled[index]!.then(() => undefined); });
    void result.then(outcomes => {
      if (outcomes instanceof Map || retryableRenewalError(outcomes)) return;
      // The batch failed but some runs renewed alone: the runs that failed
      // alone are the cause, so keep them out of later batches.
      void Promise.all(settled).then(results => {
        if (!results.includes("renewed")) return;
        results.forEach((result, index) => { if (result === "failed") rows[index]!.state.solo = true; });
      });
    });
    batches.push(result);
  }
  void Promise.all(batches).finally(() => {
    if (schedule.flushing === flush) schedule.flushing = null;
    scheduleRenewals(db, schedule);
  });
  scheduleRenewals(db, schedule);
}

async function attemptAdvancedUnderOwner(binding: RenewalInput): Promise<boolean> {
  const [row] = await livenessDb(binding.db).transaction(async tx => {
    await tx.execute(sql`select set_config('statement_timeout', ${`${RENEWAL_STATEMENT_TIMEOUT_MS}ms`}, true)`);
    return tx.select({ attempt: nativeRunFinalizations.attempt, leaseOwner: nativeRunFinalizations.leaseOwner })
      .from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.runId, binding.runId), eq(nativeRunFinalizations.companyId, binding.companyId)))
      .limit(1);
  });
  return row?.leaseOwner === binding.leaseOwner && row.attempt > binding.attempt;
}

export function startNativeSessionExecutionLeaseRenewal(input: RenewalInput): NativeExecutionLeaseRenewal {
  let owners = renewals.get(input.db);
  if (!owners) { owners = new Map(); renewals.set(input.db, owners); }
  let state = owners.get(input.leaseOwner);
  if (state) {
    if (state.input.runId !== input.runId || state.input.companyId !== input.companyId
      || state.input.issueId !== input.issueId || state.input.attempt > input.attempt
      || state.input.controller.bootId !== input.controller.bootId || state.input.remote !== input.remote) {
      throw new Error("native_session_renewal_binding_changed");
    }
    if (state.lost) throw state.lost;
    if (input.attempt > state.input.attempt) {
      state.input = { ...state.input, attempt: input.attempt, onLost: input.onLost, controller: input.controller,
        controllerGeneration: input.controllerGeneration ?? state.input.controllerGeneration };
      state.adopt(input.confirmedDeadline
        ?? performance.now() + (input.remote ? REMOTE_CONTROLLER_LEASE_MS : NATIVE_SESSION_EXECUTION_LEASE_TTL_MS));
    }
    state.references += 1;
  } else {
    const ttlMs = input.remote ? REMOTE_CONTROLLER_LEASE_MS : NATIVE_SESSION_EXECUTION_LEASE_TTL_MS;
    const intervalMs = input.remote ? REMOTE_CONTROLLER_LEASE_MS / 3 : NATIVE_SESSION_EXECUTION_LEASE_RENEW_INTERVAL_MS;
    const schedule = renewalSchedule(input.db);
    const lose = (error: unknown) => {
      if (state!.lost) return;
      state!.lost = error instanceof Error ? error : new Error("native_session_lease_lost");
      schedule.leases.delete(state!);
      scheduleRenewals(input.db, schedule);
      clearTimeout(state!.deadline);
      state!.loss = Promise.resolve().then(state!.input.onLost).catch(() => undefined);
    };
    const deadline = (delay: number) => {
      const timer = setTimeout(() => {
        recordMissedLeaseRenewal();
        lose(new Error("native_session_lease_renewal_deadline"));
      }, Math.max(0, delay));
      timer.unref?.();
      return timer;
    };
    const renewed = (confirmedDeadline: number) => {
      // A late database response cannot restore local authority after loss
      // or recreate a timer after the final caller has stopped.
      if (state!.references === 0) return;
      state!.adopt(confirmedDeadline);
    };
    const failed = async (error: unknown, binding: RenewalInput) => {
      if (state!.input !== binding) return;
      // A cancelled statement can retry at the next tick, but does not
      // extend the ownership deadline. Never queue overlapping attempts.
      if (retryableRenewalError(error)) return;
      const advanced = await attemptAdvancedUnderOwner(binding).catch(() => null);
      if (advanced !== false || state!.input !== binding) return;
      lose(error);
    };
    // Fork: one line for a try that renewed nothing, or only after the row was busy. Until it ends, a lease that is
    // running out leaves no other trace: a cancelled try is retried, and a skipped row is not an error.
    // `renewedTry`: the try that did renew. Its line comes after the renewal, so that it names the renewed lease's rest.
    const report = (why: string, skipped: boolean, renewedTry?: number) => {
      if (state!.references === 0) return;
      const now = performance.now();
      const line = { runId: state!.input.runId, try: renewedTry ?? state!.tries, why, skipped, waitedMs: Math.round(now - state!.tryStartedAt),
        leaseLeftMs: Math.round(state!.confirmedDeadline - now) };
      if (renewedTry) logger.info(line, "native execution lease renewed late: its row was busy");
      else logger.warn(line, "native execution lease renewal missed");
    };
    const renew = async (outcome: BatchOutcome, binding: RenewalInput): Promise<RenewalResult> => {
      let retrySoon = false, moreSql = false;
      try {
        if (state!.lost) return "settled";
        if ("renewed" in outcome) { renewed(outcome.renewed); return "renewed"; }
        if ("lost" in outcome) { moreSql = true; report(outcome.lost, false); await failed(new Error("native_session_lease_lost"), binding); return "failed"; }
        if ("failed" in outcome && retryableRenewalError(outcome.failed)) {
          // A cancelled shared statement says nothing about any one lease:
          // extend nothing and retry soon. Each run's own deadline still
          // detaches it if renewals keep failing.
          retrySoon = true;
          report(missedRenewalReason(outcome.failed), false);
          state!.nextRenewAt = Math.min(state!.nextRenewAt, performance.now() + RENEWAL_BATCH_RETRY_MS);
          return "settled";
        }
        // Renew alone: the single path decides this row, and when the batch
        // failed for another reason, a bad row costs only its own run.
        moreSql = true;
        const skipped = "alone" in outcome && outcome.skipped === true;
        return await renewNativeSessionExecutionLeaseDeadline({ ...binding, leaseTtlMs: ttlMs,
          reacquire: reacquires(binding) ? { controllerGeneration: binding.controllerGeneration! } : undefined })
          .then((confirmed): RenewalResult => { const { tries } = state!; renewed(confirmed);
            if (skipped) report("busy", skipped, tries); state!.solo = false; return "renewed"; },
            async (error: unknown): Promise<RenewalResult> => { report(missedRenewalReason(error), skipped);
              await failed(error, binding); return "failed"; });
      } finally {
        state!.busy = false;
        // A tick that passed while this attempt was in flight is skipped, as
        // a fixed interval would skip it: a slow database gets no extra load.
        if (!retrySoon) {
          const now = performance.now();
          while (state!.nextRenewAt <= now) state!.nextRenewAt += intervalMs;
        }
        // The batch reschedules once for all of its runs that settled with
        // it; only a run that needed more SQL reschedules on its own.
        if (moreSql) scheduleRenewals(input.db, schedule);
      }
    };
    const confirmedDeadline = input.confirmedDeadline ?? performance.now() + ttlMs;
    const adopt = (confirmed: number) => {
      if (state!.lost || confirmed <= state!.confirmedDeadline) return;
      state!.tries = 0;
      clearTimeout(state!.deadline);
      state!.confirmedDeadline = confirmed;
      state!.deadline = deadline(confirmed - performance.now());
    };
    state = { input, references: 1, pending: Promise.resolve(), busy: false, lost: null,
      deadline: deadline(confirmedDeadline - performance.now()), confirmedDeadline, loss: Promise.resolve(), adopt,
      nextRenewAt: performance.now() + intervalMs, intervalMs, ttlMs, solo: false, tries: 0, tryStartedAt: performance.now(), renew };
    owners.set(input.leaseOwner, state);
    schedule.leases.add(state);
    scheduleRenewals(input.db, schedule);
  }
  const owned = state;
  let stopped = false;
  return { remainingMs: () => owned.lost ? 0 : Math.max(0, owned.confirmedDeadline - performance.now()), stop: async () => {
    if (!stopped) {
      stopped = true;
      if (--owned.references === 0) {
        const schedule = renewalSchedule(input.db);
        schedule.leases.delete(owned);
        scheduleRenewals(input.db, schedule);
        clearTimeout(owned.deadline);
        owners!.delete(input.leaseOwner);
      }
    }
    await owned.pending;
    await owned.loss;
    if (owned.lost) throw owned.lost;
  } };
}

/** Whether this controller (its boot) still holds the run's execution lease, by the database clock. */
export async function nativeExecutionLeaseHeldByThisController(db: Pick<Db, "select">, binding: NativeExecutionBinding): Promise<boolean> {
  const [held] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.runId, binding.runId),
    eq(nativeRunFinalizations.controllerBootId, currentControllerBootId()),
    eq(nativeRunFinalizations.leaseOwner, binding.leaseOwner),
    eq(nativeRunFinalizations.controllerGeneration, binding.controllerGeneration),
    sql`${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()`,
  )).limit(1);
  return Boolean(held);
}
