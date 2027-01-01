import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { activityLog, companies, environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

/** The start may not ask the provider for a sandbox (again). */
export class SandboxStartStopped extends Error {}
const EMERGENCY_STOPPED = "Company Emergency STOP cancelled sandbox acquisition";

/** The retry loop and the replacement path outlive the original run-admission
 * check. A quick Resume must not authorize the next attempt of a run that the
 * STOP ended. Any other cancelled run asks for nothing new either. But a wake
 * that it sent can have started the sandbox, and only the lease that a wake
 * brings lets its cancellation stop the sandbox again: it may finish that one. */
export async function checkSandboxStart(db: Db, companyId: string, runId?: string | null, finishesOwnWake = false) {
  // STOP and Resume take this row FOR UPDATE, and so exclude this lock. A new
  // task only counts up in it, and no start waits for that.
  const [company] = await db.select({ status: companies.status, reason: companies.pauseReason })
    .from(companies).where(eq(companies.id, companyId)).for("key share");
  if (!company) throw new SandboxStartStopped("Sandbox acquisition company is unavailable");
  if (company.status === "paused" && company.reason === "emergency_stop") throw new SandboxStartStopped(EMERGENCY_STOPPED);
  if (!runId) return;
  // Not in the statement above: that one doesn't see what a press has written
  // to other rows while the lock waited for it. The STOP can end a run itself
  // or through the pause of its agent, with several codes, and a run can carry
  // the stamp of an older pause. The press's own entry in the activity log
  // commits with the pause and tells them all.
  const [run] = await db.select({
    cancelled: sql<boolean>`${heartbeatRuns.status} = 'cancelled'`,
    emergency: sql<boolean>`${heartbeatRuns.errorCode} is not distinct from 'company_emergency_stop'
      or ${heartbeatRuns.resultJson}#>>'{pauseStop,companyPauseReason}' is not distinct from 'emergency_stop'
      or (${heartbeatRuns.status} = 'cancelled' and exists (select 1 from ${activityLog} press
        where press.company_id = ${heartbeatRuns}.company_id and press.entity_type = 'company' and press.entity_id = ${companyId}
          and press.action = 'company.emergency_stopped' and press.created_at >= ${heartbeatRuns}.started_at))`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (run?.emergency) throw new SandboxStartStopped(EMERGENCY_STOPPED);
  if (run?.cancelled && !finishesOwnWake) throw new SandboxStartStopped("Run cancelled during sandbox acquisition");
}

export const SANDBOX_WAKE_KEY = "sandboxWakeAttempt";

export function releasedSandboxWake() {
  return and(eq(environmentLeases.status, "released"),
    sql`${environmentLeases.metadata}->${SANDBOX_WAKE_KEY}->>'leaseId' = ${environmentLeases.id}::text`);
}

// A stop sent while a wake is still on the wire can finish before the wake.
// The RPC deadline is the fallback if the requesting process dies.
export function sandboxWakeDeadline(lease: Pick<EnvironmentLease, "id" | "metadata">) {
  const mark = lease.metadata?.[SANDBOX_WAKE_KEY] as { leaseId?: unknown; until?: unknown } | undefined;
  return mark?.leaseId === lease.id && typeof mark.until === "number" && Number.isSafeInteger(mark.until)
    ? mark.until : 0;
}

/** Before each wake, bind the possible side effect to the old allocation.
 * There is no new lease yet. A timeout is not proof that it stayed asleep.
 * The company check comes last: no company lock is held waiting on a lease,
 * and no DB lock is held during the RPC. */
export async function wakeReusableSandbox<T>(db: Db, lease: EnvironmentLease, runId: string,
  timeoutMs: number, send: () => Promise<T>): Promise<T> {
  const attempt = randomUUID();
  const target = and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id),
    eq(environmentLeases.provider, lease.provider!), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    sql`${environmentLeases.heartbeatRunId} is not distinct from ${lease.heartbeatRunId}`);
  const own = and(target, sql`${environmentLeases.metadata}->${SANDBOX_WAKE_KEY}->>'attempt' = ${attempt}`);
  await db.transaction(async tx => {
    // Lock the selected generation before computing the RPC deadline. The
    // pause skips a locked lease and comes back for it after committing.
    const [current] = await tx.select({ status: environmentLeases.status, reason: environmentLeases.failureReason,
      metadata: environmentLeases.metadata }).from(environmentLeases).where(target).for("no key update");
    const selected = current?.status === lease.status
      && (current.metadata?.pendingCleanupAttemptId ?? null) === (lease.metadata?.pendingCleanupAttemptId ?? null);
    const sent = current?.metadata?.[SANDBOX_WAKE_KEY] as { leaseId?: unknown; runId?: unknown } | undefined;
    await checkSandboxStart(tx as unknown as Db, lease.companyId, runId, selected && sent?.leaseId === lease.id && sent.runId === runId);
    if (current?.status === "pending_cleanup" && current.reason === "company_emergency_stop") throw new SandboxStartStopped(EMERGENCY_STOPPED);
    // Another writer has changed the row, and it wasn't a STOP. Leave it alone:
    // the start goes on as it would without a note, and the handoff decides.
    if (!selected) return;
    const until = Date.now() + timeoutMs + 5_000; // include dispatch/settlement time on loss of the caller
    await tx.update(environmentLeases).set({
      metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({
        [SANDBOX_WAKE_KEY]: { leaseId: lease.id, runId, attempt, until },
      })}::jsonb`,
    }).where(target);
  });

  const result = await Promise.resolve().then(send).then(value => ({ value }), (error: unknown) => ({ error }));
  const settled = await db.transaction(async tx => {
    const [current] = await tx.select({ status: environmentLeases.status, metadata: environmentLeases.metadata })
      .from(environmentLeases).where(own).for("no key update");
    if (!current) return "note gone";
    const close = current.metadata?.emergencySandboxClose as { leaseId?: string; deadline?: number } | undefined;
    const stopping = current.status === "pending_cleanup" && close?.leaseId === lease.id
      && current.metadata?.pendingCleanupInFlight !== true && current.metadata?.sandboxStopAndRetain != null;
    if (stopping) await notifyDeliveryWork(tx, DELIVERY_QUEUES.environmentCleanup);
    // Remain visible between tries, including a timeout followed by backoff.
    // Handoff changes the lease id; a confirmed stop clears the mark.
    await tx.update(environmentLeases).set({
      metadata: sql`jsonb_set(${environmentLeases.metadata}, '{sandboxWakeAttempt,until}', '0'::jsonb)
        || ${JSON.stringify(stopping ? { pendingCleanupRetryAfterMs: close.deadline } : {})}::jsonb`,
    }).where(own);
    return stopping ? "stop reserved" : "noted";
  });
  if (settled === "stop reserved") throw new SandboxStartStopped(EMERGENCY_STOPPED);
  // A confirmed stop clears the note, and so does another writer's copy of the
  // row. Only a STOP withholds the provider's answer: a run cancelled otherwise
  // needs it for its own stop.
  if (settled === "note gone") await checkSandboxStart(db, lease.companyId, runId, true);
  if ("error" in result) throw result.error;
  return result.value;
}
