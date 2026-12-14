import { and, eq, sql, type SQL } from "drizzle-orm";
import { controllerInstances, environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_DEFAULT_MS } from "@paperclipai/adapter-utils";
import { currentControllerBootId } from "../controller-process-identity.js";
import { currentProcessProbe, proveOwnerGone } from "../owner-proof.js";
import { proveControllerInstance } from "../controller-instance-lease.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";

export const NATIVE_WARM_SESSION_CLOSED_EVENT = "native.warm_session_closed";
export const FOREIGN_WARM_OWNER_CLOSE_MARGIN_MS = 2 * 60_000;
export const FOREIGN_WARM_OWNER_WAIT_MS = 150_000;
export const FOREIGN_WARM_OWNER_HOLD_CODE = "native_foreign_warm_owner_unreleased";
export const FOREIGN_WARM_OWNER_WAIT_RETRY_REASON = "foreign_warm_owner_wait";
export const FOREIGN_WARM_OWNER_RETRY_MS = 30_000;

const warmIdleTimeoutMsSql = (run: typeof heartbeatRuns) => sql`coalesce((${run.runnerProfileJson}
  #>> '{nativeExecutionInput,session,lifecyclePolicy,idleTimeoutMs}')::bigint, ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_DEFAULT_MS})`;

export function foreignWarmOwnerHoldsSql(runId: SQL | string): SQL {
  const bootId = currentControllerBootId();
  return sql`exists (select 1 from ${heartbeatRuns} owner_run
    join ${nativeRunFinalizations} owner_final on owner_final.run_id = owner_run.id and owner_final.company_id = owner_run.company_id
    left join ${controllerInstances} owner_boot on owner_boot.boot_id = owner_final.controller_boot_id
    where owner_run.id = ${runId}
      and owner_final.controller_boot_id is not null and owner_final.controller_boot_id <> ${bootId}
      and owner_run.runner_profile_json #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' = 'warm'
      and owner_run.status = 'succeeded' and owner_run.finished_at is not null
      and owner_run.finished_at + make_interval(secs => (coalesce((owner_run.runner_profile_json
        #>> '{nativeExecutionInput,session,lifecyclePolicy,idleTimeoutMs}')::bigint, ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_DEFAULT_MS})
        + ${FOREIGN_WARM_OWNER_CLOSE_MARGIN_MS}) / 1000.0) > now()
      and owner_boot.stopped_at is null and owner_boot.fenced_at is null
      and not exists (select 1 from ${heartbeatRunEvents} closed where closed.company_id = owner_run.company_id
        and closed.run_id = owner_run.id and closed.event_type = ${NATIVE_WARM_SESSION_CLOSED_EVENT}))`;
}

export type ForeignWarmOwner = {
  runId: string; bootId: string; providerLeaseId: string; closesBy: Date;
  stamp: Pick<typeof nativeRunFinalizations.$inferSelect, "controllerPid" | "controllerHostHash" | "controllerProcessStartedAt" | "updatedAt">;
};

export async function readForeignWarmOwner(db: Db, input: { companyId: string; runId: string; providerLeaseId: string })
  : Promise<ForeignWarmOwner | null> {
  const [row] = await db.select({ owner: nativeRunFinalizations, finishedAt: heartbeatRuns.finishedAt,
    idleTimeoutMs: warmIdleTimeoutMsSql(heartbeatRuns) })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      foreignWarmOwnerHoldsSql(input.runId))).limit(1);
  if (!row?.owner.controllerBootId || !row.finishedAt) return null;
  return { runId: input.runId, bootId: row.owner.controllerBootId, providerLeaseId: input.providerLeaseId,
    closesBy: new Date(row.finishedAt.getTime() + Number(row.idleTimeoutMs) + FOREIGN_WARM_OWNER_CLOSE_MARGIN_MS),
    stamp: row.owner };
}

export async function foreignWarmOwnerProcessGone(owner: ForeignWarmOwner): Promise<boolean> {
  const proof = await proveOwnerGone({
    kind: "local", scope: "native_warm_session", generation: null, host: null,
    processSpace: owner.stamp.controllerHostHash, processSpaceUnrecorded: owner.stamp.controllerHostHash == null,
    bootId: owner.bootId, pid: owner.stamp.controllerPid,
    processStartedAt: owner.stamp.controllerProcessStartedAt?.toISOString() ?? null,
    touchedAt: owner.stamp.updatedAt.toISOString(),
  }, { ...currentProcessProbe(), readOnly: true });
  return proof.verdict === "gone";
}

export async function fenceDeadForeignWarmOwner(db: Db, owner: ForeignWarmOwner): Promise<boolean> {
  const state = await proveControllerInstance(db, owner.bootId, owner.stamp.updatedAt).catch(() => null);
  return state === "fenced" || state === "stopped";
}

export async function requestForeignWarmOwnerRelease(db: Db, input: { companyId: string; runId: string; owner: ForeignWarmOwner }) {
  const wait = { runId: input.owner.runId, controllerBootId: input.owner.bootId, providerLeaseId: input.owner.providerLeaseId };
  await db.transaction(async tx => {
    const [marked] = await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ warmOwnerWait: wait })}::jsonb`,
    }).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      eq(heartbeatRuns.status, "running"))).returning({ id: heartbeatRuns.id });
    if (marked) await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerRelease, input.owner.runId);
  });
}

export async function successorWaitsForWarmOwner(db: Db, owner: {
  companyId: string; agentId: string; runId: string; providerLeaseId: string;
}): Promise<boolean> {
  const wait = sql`${heartbeatRuns.runnerProfileJson}->'warmOwnerWait'`;
  const [waiting] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, owner.companyId), eq(heartbeatRuns.agentId, owner.agentId), eq(heartbeatRuns.status, "running"),
    sql`${wait}->>'runId' = ${owner.runId}`, sql`${wait}->>'controllerBootId' = ${currentControllerBootId()}`,
    sql`${wait}->>'providerLeaseId' = ${owner.providerLeaseId}`)).limit(1);
  return Boolean(waiting);
}

export async function warmSessionClosed(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [closed] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, NATIVE_WARM_SESSION_CLOSED_EVENT))).limit(1);
  return Boolean(closed);
}

export class ForeignWarmOwnerHoldError extends Error {
  readonly code = FOREIGN_WARM_OWNER_HOLD_CODE;
  constructor(readonly owner: ForeignWarmOwner,
    readonly reason: "owner_alive_unreleased" | "owner_fence_pending" | "owner_dead_unproven") {
    super(reason === "owner_alive_unreleased"
      ? "The previous run's warm session on this sandbox is still held by another controller and was not released. The sandbox and its files are kept; this task continues when that controller releases it or stops."
      : reason === "owner_fence_pending"
        ? "The controller that held the previous run's warm session on this sandbox stopped, and its lease has not ended yet. The sandbox and its files are kept; this task continues automatically when that lease ends."
        : "The controller that held the previous run's warm session on this sandbox stopped without proof that its Runner exited. The sandbox and its files are kept for recovery.");
    this.name = "ForeignWarmOwnerHoldError";
  }
}

export async function readmitForeignWarmOwnerWaiters(db: Db, input: { companyId: string; ownerRunId: string }): Promise<number> {
  return db.transaction(async tx => {
    const readmitted = await tx.update(heartbeatRuns).set({ scheduledRetryAt: sql`now()`, updatedAt: new Date() }).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.status, "scheduled_retry"),
      eq(heartbeatRuns.scheduledRetryReason, FOREIGN_WARM_OWNER_WAIT_RETRY_REASON), sql`${heartbeatRuns.scheduledRetryAt} > now()`,
      sql`${heartbeatRuns.retryOfRunId} in (select held.id from ${heartbeatRuns} held where held.company_id = ${input.companyId}
        and held.runner_profile_json->'warmOwnerWait'->>'runId' = ${input.ownerRunId})`,
    )).returning({ id: heartbeatRuns.id });
    if (readmitted.length > 0) await notifyScheduledRetryDispatch(tx, { companyId: input.companyId });
    return readmitted.length;
  });
}

export const NATIVE_WARM_SESSION_CLOSE_SUPERSEDED_EVENT = "native.warm_session_close_superseded";

export async function warmOwnerSupersededByForeignRun(db: Db, owner: { companyId: string; runId: string; providerLeaseId: string })
  : Promise<string | null> {
  const successorRunId = sql`(${environmentLeases.metadata}->'reusableLeaseSuccessor'->>'successorRunId')`;
  const [row] = await db.select({ successorRunId: sql<string>`${successorRunId}` }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.heartbeatRunId, owner.runId),
    eq(environmentLeases.providerLeaseId, owner.providerLeaseId), sql`${successorRunId} is not null`,
    sql`${successorRunId} <> ${owner.runId}`,
    sql`exists (select 1 from ${nativeRunFinalizations} successor where successor.company_id = ${owner.companyId}
      and successor.run_id::text = ${successorRunId} and successor.controller_boot_id is not null
      and successor.controller_boot_id <> ${currentControllerBootId()})`,
  )).limit(1);
  return row?.successorRunId ?? null;
}

async function readFencedWarmOwner(db: Db, input: { companyId: string; runId: string }) {
  const bootId = currentControllerBootId();
  const [row] = await db.select({
    finishedAt: heartbeatRuns.finishedAt, idleTimeoutMs: warmIdleTimeoutMsSql(heartbeatRuns),
    bootId: nativeRunFinalizations.controllerBootId, fencedAt: controllerInstances.fencedAt })
    .from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .innerJoin(controllerInstances, eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      sql`${nativeRunFinalizations.controllerBootId} <> ${bootId}`, sql`${controllerInstances.fencedAt} is not null`,
      sql`${controllerInstances.stoppedAt} is null`, eq(heartbeatRuns.status, "succeeded"),
      sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' = 'warm'`,
      sql`not exists (select 1 from ${heartbeatRunEvents} closed where closed.company_id = ${input.companyId}
        and closed.run_id = ${input.runId} and closed.event_type = ${NATIVE_WARM_SESSION_CLOSED_EVENT})`)).limit(1);
  if (!row?.finishedAt || !row.bootId) return null;
  const closesBy = new Date(row.finishedAt.getTime() + Number(row.idleTimeoutMs) + FOREIGN_WARM_OWNER_CLOSE_MARGIN_MS);
  return closesBy.getTime() > Date.now() ? { ...row, bootId: row.bootId, closesBy } : null;
}

export async function fencedWarmOwnerHold(db: Db, input: {
  companyId: string; priorRunId: string; providerLeaseId: string;
}): Promise<ForeignWarmOwnerHoldError | null> {
  const owner = await readFencedWarmOwner(db, { companyId: input.companyId, runId: input.priorRunId });
  if (!owner) return null;
  return new ForeignWarmOwnerHoldError({ runId: input.priorRunId, bootId: owner.bootId, providerLeaseId: input.providerLeaseId,
    closesBy: owner.closesBy, stamp: { controllerPid: null, controllerHostHash: null, controllerProcessStartedAt: null, updatedAt: new Date() } },
  "owner_dead_unproven");
}

export function findForeignWarmOwnerHold(error: unknown): ForeignWarmOwnerHoldError | null {
  for (let cause = error, depth = 0; cause && depth < 6; cause = (cause as { cause?: unknown }).cause, depth++) {
    if (cause instanceof ForeignWarmOwnerHoldError) return cause;
  }
  return null;
}
