import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, gt, inArray, isNotNull, ne, sql } from "drizzle-orm";
import { currentControllerBootId } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, readActiveNativeTurn, type NativeCommandOwnerTarget } from "./native-command-delivery.js";

/**
 * A manual agent Pause of a turn that another controller runs. The lifecycle worker that carries out the Pause
 * can be on any controller, and only the one with the session can end the turn. The Pause therefore leaves its
 * request in the run's own `pauseTurnStop` mark (pause-turn-before-cancel.ts), and the run's owner delivers it here,
 * beside a person's Stop. It is not a personStop: Resume starts the work again (agent-pause-resume.ts).
 *
 * pending: asked, and from `dispatchedAt` on, sent. acknowledged: the turn was interrupted. unconfirmed: the
 * owner could not end it, so the Pause cancels the run. The Pause also does so when no answer comes in time.
 */
export type PauseTurnInterrupt = { turnId: string; state: "pending" | "acknowledged" | "unconfirmed"; dispatchedAt?: string };

const mark = sql`${heartbeatRuns.resultJson}->'pauseTurnStop'`;

/** The live turn of a run whose owner is another controller with a current lease; null when this process has to act itself. */
export async function pauseTurnOnAnotherController(db: Db, companyId: string, runId: string): Promise<string | null> {
  if (!crossProcessWorkEnabled()) return null;
  const [owner] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
    isNotNull(nativeRunFinalizations.controllerBootId), ne(nativeRunFinalizations.controllerBootId, currentControllerBootId()),
    gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`))).limit(1);
  return owner ? readActiveNativeTurn(db, companyId, runId) : null;
}

/** Owner side: the pending Pause requests of this controller's live executions. Returns whether one needs another look. */
export async function deliverOwnedPauseTurnStops(db: Db, runIds: string[], bootId: string, signal: AbortSignal): Promise<boolean> {
  const rows = await db.select({ runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
    generation: nativeRunFinalizations.controllerGeneration, interrupt: sql<PauseTurnInterrupt>`${mark}->'interrupt'` })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
      inArray(heartbeatRuns.id, runIds), eq(heartbeatRuns.status, "running"), eq(nativeRunFinalizations.controllerBootId, bootId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`), sql`${mark}#>>'{interrupt,state}' = 'pending'`));
  let again = false;
  for (const { runId, companyId, generation, interrupt: { turnId } } of rows) {
    signal.throwIfAborted();
    if (!activeNativeExecutionRunIds.has(runId)) continue;
    const target = { companyId, runId, owner: { bootId, generation } };
    if (await readActiveNativeTurn(db, companyId, runId) !== turnId) {
      // The turn is over. Interrupted, by a Stop or an earlier send, it is what this Pause asked for. A turn that
      // ended by itself must not count as paused, so the mark goes.
      await settle(db, target, turnId, await turnInterrupted(db, target, turnId) ? "acknowledged" : null);
      continue;
    }
    const { interruptAttachedPersonTurn } = await import("./native-session-executor.js");
    // A claim the database refused sent nothing: this pass fails and is repeated. Only a failed send is unconfirmed.
    const claimFailures: unknown[] = [];
    const result = await interruptAttachedPersonTurn(runId, turnId, () => claimDispatch(db, target, turnId)
      .catch(error => { claimFailures.push(error); return false; })).catch(() => null);
    if (claimFailures.length) throw claimFailures[0];
    // Not attached here yet, or no longer this controller's: the attachment, or the next owner, looks again.
    if (result === undefined) continue;
    // The turn ended before the interrupt, and that is not stored yet: look again. The Pause's time limit still runs.
    if (result === "no_turn") again = true;
    else await settle(db, target, turnId, result ? "acknowledged" : "unconfirmed");
  }
  return again;
}

const pendingFor = ({ companyId, runId }: NativeCommandOwnerTarget, turnId: string) => and(
  eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"),
  sql`${mark}->'interrupt' @> ${JSON.stringify({ turnId, state: "pending" })}::jsonb`);

/** Recorded as sent, by the run's current owner only, before the provider call. A repeated send keeps the first time. */
function claimDispatch(db: Db, target: NativeCommandOwnerTarget, turnId: string) {
  return db.transaction(async tx => {
    if (!await lockNativeCommandOwner(tx, target)) return false;
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(pendingFor(target, turnId)).for("no key update");
    if (!run || !await nativeCommandOwnerLive(tx, target)) return false;
    await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{pauseTurnStop,interrupt,dispatchedAt}',
      coalesce(${mark}#>'{interrupt,dispatchedAt}', to_jsonb(clock_timestamp())))` }).where(eq(heartbeatRuns.id, target.runId));
    return true;
  });
}

/** null removes the mark. A request the Pause has given up on, or replaced, stays as it is. */
async function settle(db: Db, target: NativeCommandOwnerTarget, turnId: string, state: "acknowledged" | "unconfirmed" | null) {
  await db.update(heartbeatRuns).set({ resultJson: state === null ? sql`${heartbeatRuns.resultJson} - 'pauseTurnStop'`
    : sql`jsonb_set(${heartbeatRuns.resultJson}, '{pauseTurnStop,interrupt,state}', ${JSON.stringify(state)}::jsonb)` })
    .where(pendingFor(target, turnId));
}

async function turnInterrupted(db: Db, { companyId, runId }: NativeCommandOwnerTarget, turnId: string) {
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.interrupted"),
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${turnId}`)).limit(1);
  return Boolean(event);
}
