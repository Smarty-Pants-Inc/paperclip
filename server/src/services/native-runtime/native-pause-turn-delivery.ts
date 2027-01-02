import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { activeNativeExecutionRunIds, nativeExecutionOwnedHere } from "./native-active-runs.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, readActiveNativeTurn, type NativeCommandOwnerTarget } from "./native-command-delivery.js";
import { nativeExecutionLeaseHeldByThisController } from "./native-execution-lease.js";
import { reportsOnlyProviderMessage } from "./own-question-wait.js";

/** Delivery state only. Not pauseTurnStop: neither the request nor a successful RPC
 * proves a Pause ended a turn. Pi reports even a stopped turn as turn.completed. */
export type PauseTurnRequest = {
  id: string;
  requestedAt: string;
  turnId: string | null; // null while waiting on a person's Stop, or on the result of a turn that is over
  state: "pending" | "acknowledged" | "unconfirmed";
  dispatchedAt?: string;
  dispatchedBy?: { bootId: string; generation: number };
  /** The Pause ended the turn after the agent had reported its result: the run is not paused, but a message can be unanswered. */
  endedTurn?: true;
};

export const pauseRequest = sql`${heartbeatRuns.resultJson}->'pauseTurnRequest'`;
export const requestLive = sql<boolean>`(${pauseRequest}->>'requestedAt')::timestamptz + interval '30 seconds' > clock_timestamp()`;
/** Pi refuses an interrupt of a turn that it is ending, for the up to 8 s in which it saves that turn. A refusal counts
 * against the run only once the provider has had the 10 s that an interrupt has. */
export const refusalOpen = sql<boolean>`coalesce((${pauseRequest}->>'dispatchedAt')::timestamptz + interval '10 seconds' > clock_timestamp(), false)`;

type Target = NativeCommandOwnerTarget & { request: PauseTurnRequest };
type Turn = { companyId: string; runId: string; turnId: string };

/** How a turn ended, by its own last words. Pi puts the list of messages it answered on the final of a turn that it finished,
 * and none on the one with which it closes a stopped turn: "Stopped.", alone or below what it had written. Null: neither is there. */
export async function readTurnEnding(db: Pick<Db, "select">, { companyId, runId, turnId }: Turn): Promise<"finished" | "stopped" | null> {
  const event = sql`${heartbeatRunEvents.payload}->'prpEvent'`;
  const [final] = await db.select({ answers: sql<boolean>`jsonb_typeof(${event}#>'{payload,answers}') is not distinct from 'array'`,
    stopped: sql<boolean>`coalesce(${event}#>>'{payload,text}' ~ '(^|\n\n)Stopped\\.$', false)` }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${event}->>'turnId' = ${turnId}`, sql`${event}#>>'{payload,kind}' = 'agentMessage'`, sql`${event}#>>'{payload,channel}' = 'final'`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return !final ? null : final.answers ? "finished" : final.stopped ? "stopped" : null;
}

/** Whether the Pause that was sent to this turn is what ended it. A provider that leaves no words of its own about that is
 * believed when it took the interrupt, or when its answer to it is still on the way. */
export async function pauseEndedTurn(db: Pick<Db, "select">, scope: Omit<Turn, "turnId">, turnId: string | null | undefined,
  saved: Record<string, unknown> | null | undefined) {
  const request = saved?.pauseTurnRequest as PauseTurnRequest | undefined;
  if (!turnId || request?.turnId !== turnId || !request.dispatchedAt || saved?.nativeCancellation) return false;
  const ending = await readTurnEnding(db, { ...scope, turnId });
  return ending ? ending === "stopped" : request.state !== "unconfirmed";
}

/** The run's record as its result is accepted, for the writer that holds the run's lock. Only here does a request become
 * pauseTurnStop: the answer has been checked, and a stopped turn's last words stand in for the result that it still owed,
 * the Runner's own (provider:...:agent-message) or a conversation's (nativeConversationReplyResult). A result that the
 * agent reported itself is never marked, whatever came after it: only the request keeps that the Pause ended the turn. */
export async function acceptPausedTurn(tx: Pick<Db, "select">, scope: Omit<Turn, "turnId">, turnId: string | null | undefined,
  saved: Record<string, unknown>, result: { continuation?: { idempotencyKey?: string } | null }) {
  if (!await pauseEndedTurn(tx, scope, turnId, saved)) return saved;
  const { pauseTurnRequest, ...rest } = saved as { pauseTurnRequest: PauseTurnRequest };
  return reportsOnlyProviderMessage(result) || result.continuation?.idempotencyKey?.startsWith("conversation-reply:")
    ? { ...rest, pauseTurnStop: { requestedAt: pauseTurnRequest.dispatchedAt } }
    : { ...rest, pauseTurnRequest: { ...pauseTurnRequest, endedTurn: true } };
}

/** The send and its answer each need the same request, generation and a live lease after the last lock wait. No locks across
 * the RPC. The send also needs the execution that holds the run here: another start, or a finalizer, on this boot and
 * generation is not it, and a start that is being cancelled has no turn to interrupt. */
async function change(db: Db, target: Target, step: "dispatch" | "acknowledged" | "unconfirmed", signal?: AbortSignal) {
  const { companyId, runId, owner, request } = target;
  const result = heartbeatRuns.resultJson;
  const dispatch = step === "dispatch";
  const binding = nativeExecutionOwnedHere({ companyId, runId });
  const mayDispatch = () => !signal?.aborted && binding?.controllerGeneration === owner.generation
    && nativeExecutionOwnedHere({ companyId, runId }) === binding;
  return db.transaction(async tx => {
    if (dispatch && !mayDispatch() || !await lockNativeCommandOwner(tx, target)) return false;
    const scope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"),
      sql`${pauseRequest}->>'id' = ${request.id}`, sql`${pauseRequest}->>'turnId' = ${request.turnId}`);
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(scope).for("no key update");
    if (!run || !await nativeCommandOwnerLive(tx, target)) return false;
    if (dispatch && !(await nativeExecutionLeaseHeldByThisController(tx, binding!) && mayDispatch())) return false;
    const [written] = await tx.update(heartbeatRuns).set({ resultJson: dispatch
      ? sql`jsonb_set(${result}, '{pauseTurnRequest}', ${pauseRequest} ||
          jsonb_build_object('dispatchedAt', clock_timestamp(), 'dispatchedBy', ${JSON.stringify(owner)}::jsonb))`
      : sql`jsonb_set(${result}, '{pauseTurnRequest,state}', ${JSON.stringify(step)}::jsonb)` })
      .where(and(scope, sql`${result}->'nativeCancellation' is null`, sql`${pauseRequest}->>'state' = 'pending' and ${requestLive}`,
        dispatch ? sql`${pauseRequest}->'dispatchedAt' is null and ${result}->'startupCancellation' is null
          and (${result}->'personStop' is null or (${result}#>>'{personStop,interrupt,state}' = 'acknowledged'
            and ${result}#>>'{personStop,interrupt,turnId}' <> ${request.turnId}))
          and not exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${runId}
            and ${nativeRunFinalizations.companyId} = ${companyId} and ${nativeRunFinalizations.resultId} is not null)`
          : sql`${pauseRequest}->'dispatchedAt' is not null`))
      .returning({ id: heartbeatRuns.id });
    return Boolean(written);
  });
}

async function deliver(db: Db, target: Target, signal: AbortSignal) {
  const { companyId, runId, request: { turnId } } = target;
  if (!turnId || !activeNativeExecutionRunIds.has(runId) || await readActiveNativeTurn(db, companyId, runId) !== turnId) return;
  const { interruptNativeTurn } = await import("./native-session-executor.js");
  let claimed = false;
  const sent = await interruptNativeTurn({ runId, expectedTurnId: turnId, reason: "person_stop",
    pause: { generation: target.owner.generation, claim: async () => claimed = await change(db, target, "dispatch", signal) },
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
