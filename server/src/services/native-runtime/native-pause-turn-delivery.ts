import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, gt, inArray, sql } from "drizzle-orm";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, readActiveNativeTurn, type NativeCommandOwnerTarget } from "./native-command-delivery.js";

/** Delivery state only. Not pauseTurnStop: neither the request nor a successful RPC
 * proves a Pause ended a turn. Pi reports even a stopped turn as turn.completed. */
export type PauseTurnRequest = {
  id: string;
  requestedAt: string;
  turnId: string | null; // null while waiting on a person's Stop
  state: "pending" | "acknowledged" | "unconfirmed";
  dispatchedAt?: string;
  dispatchedBy?: { bootId: string; generation: number };
};

export const pauseRequest = sql`${heartbeatRuns.resultJson}->'pauseTurnRequest'`;
export const requestLive = sql`(${pauseRequest}->>'requestedAt')::timestamptz + interval '30 seconds' > clock_timestamp()`;

type Target = NativeCommandOwnerTarget & { request: PauseTurnRequest };

/** Dispatch, answer and recording the stopped turn all need the same request,
 * generation and a live lease after the last lock wait. No locks across the RPC. */
async function change(db: Db, target: Target, step: "dispatch" | "stopped" | "acknowledged" | "unconfirmed") {
  const { companyId, runId, request } = target;
  const result = heartbeatRuns.resultJson;
  return db.transaction(async tx => {
    if (!await lockNativeCommandOwner(tx, target)) return false;
    const scope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"),
      sql`${pauseRequest}->>'id' = ${request.id}`, sql`${pauseRequest}->>'turnId' = ${request.turnId}`);
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(scope).for("no key update");
    if (!run || !await nativeCommandOwnerLive(tx, target)) return false;
    const dispatch = step === "dispatch";
    const stopped = step === "stopped";
    const [written] = await tx.update(heartbeatRuns).set({ resultJson: stopped
      ? sql`(${result} - 'pauseTurnRequest') || jsonb_build_object('pauseTurnStop', jsonb_build_object('requestedAt', ${pauseRequest}->'dispatchedAt'))`
      : dispatch ? sql`jsonb_set(${result}, '{pauseTurnRequest}', ${pauseRequest} ||
          jsonb_build_object('dispatchedAt', clock_timestamp(), 'dispatchedBy', ${JSON.stringify(target.owner)}::jsonb))`
      : sql`jsonb_set(${result}, '{pauseTurnRequest,state}', ${JSON.stringify(step)}::jsonb)` })
      .where(and(scope, sql`${result}->'nativeCancellation' is null`,
        stopped ? sql`${pauseRequest}->>'state' <> 'unconfirmed'` : sql`${pauseRequest}->>'state' = 'pending' and ${requestLive}`,
        dispatch ? sql`${pauseRequest}->'dispatchedAt' is null
          and (${result}->'personStop' is null or (${result}#>>'{personStop,interrupt,state}' = 'acknowledged'
            and ${result}#>>'{personStop,interrupt,turnId}' <> ${request.turnId}))
          and not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${runId}
            and ${nativeRunFinalizations.companyId} = ${companyId} and ${nativeRunFinalizations.resultId} is not null)`
          : sql`${pauseRequest}->'dispatchedAt' is not null`))
      .returning({ id: heartbeatRuns.id });
    return Boolean(written);
  });
}

/** Only the short reply that replaces a missing task result needs the Pause
 * disposition. An ordinary semantic finish, even during dispatch, never gets it. */
export async function recordPausedReply(db: Db, target: NativeCommandOwnerTarget, turnId: string | null | undefined, value?: unknown) {
  if (!turnId) return false;
  const request = (value as PauseTurnRequest | undefined) ?? (await db.select({ request: sql<PauseTurnRequest>`${pauseRequest}` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, target.runId), eq(heartbeatRuns.companyId, target.companyId))))[0]?.request;
  return request?.turnId === turnId && !!request.dispatchedAt && change(db, { ...target, request }, "stopped");
}

async function deliver(db: Db, target: Target, signal: AbortSignal) {
  const { companyId, runId, request: { turnId } } = target;
  if (!turnId || !activeNativeExecutionRunIds.has(runId) || await readActiveNativeTurn(db, companyId, runId) !== turnId) return;
  const { interruptNativeTurn } = await import("./native-session-executor.js");
  let claimed = false;
  const sent = await interruptNativeTurn({ runId, expectedTurnId: turnId, reason: "person_stop",
    pause: { generation: target.owner.generation, claim: async () => claimed = !signal.aborted && await change(db, target, "dispatch") },
  }).catch(error => {
    if (!claimed) throw error;
    return null;
  });
  if (!claimed || sent === "no_turn") return;
  if (sent) await change(db, target, "acknowledged");
  else if (await readActiveNativeTurn(db, companyId, runId) === turnId) await change(db, target, "unconfirmed");
}

/** A claimed request is never resent, including after controller replacement.
 * The lifecycle worker owns the deadline even when the owner disappears.
 * `apart` takes each delivery instead of waiting for it: a provider that hangs must not hold back the next agent's Pause. */
export async function deliverOwnedPauseTurnStops(db: Db, runIds: string[], bootId: string, signal: AbortSignal, apart?: (delivery: Promise<void>) => void) {
  const rows = await db.select({ runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
    generation: nativeRunFinalizations.controllerGeneration, request: sql<PauseTurnRequest>`${pauseRequest}` })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
      inArray(heartbeatRuns.id, runIds), eq(heartbeatRuns.status, "running"), eq(nativeRunFinalizations.controllerBootId, bootId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`), requestLive,
      sql`${pauseRequest}->>'state' = 'pending' and ${pauseRequest}->>'turnId' is not null and ${pauseRequest}->'dispatchedAt' is null`));
  signal.throwIfAborted();
  const deliveries = rows.map(({ runId, companyId, generation, request }) =>
    deliver(db, { companyId, runId, owner: { bootId, generation }, request }, signal));
  if (apart) deliveries.forEach(apart);
  else await Promise.all(deliveries);
}
