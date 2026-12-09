import { randomUUID } from "node:crypto";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, gt, inArray, or, sql } from "drizzle-orm";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { returnQueuedStopInput } from "../person-stop-before-turn.js";
import { logActivity } from "../activity-log.js";
import type { heartbeatService } from "../heartbeat.js";
import { logger } from "../../middleware/logger.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { notifyNativeCommand, readActiveNativeTurn, waitForNativeCommandAck } from "./native-command-delivery.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Interrupt = { companyId: string; turnId: string; attemptId?: string; dispatchedAt?: string;
  state: "pending" | "acknowledged" | "no_turn" | "unconfirmed" };
type Owner = { bootId: string; generation: number };
type Press = { pressedAt: string; userId: string | null };
/** The run cancellation a single server's Stop falls back to when its interrupt fails. */
export type PersonStopRunCancellation = Pick<ReturnType<typeof heartbeatService>, "cancelRun">;
const topic = DELIVERY_QUEUES.nativeCancellation;
const interrupt = () => sql<Interrupt | null>`${heartbeatRuns.resultJson} #> '{personStop,interrupt}'`;
const scope = (companyId: string, runId: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
const attempt = (command: Interrupt) => sql`${interrupt()}->>'turnId' = ${command.turnId}
  and ${interrupt()}->>'attemptId' is not distinct from ${command.attemptId ?? null}::text`;
const turnEnded = (types: string[]) => sql`exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId}
  and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id} and ${inArray(heartbeatRunEvents.eventType, types)}
  and ${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${interrupt()}->>'turnId')`;
// A Stop that did not land is a no-op, as the route's unmark makes one: the
// press mark goes unless it already carries a startup or returned-input receipt.
const missed = sql`case when ${heartbeatRuns.resultJson}->'startupCancellation' is null and ${heartbeatRuns.resultJson} #> '{personStop,returned}' is null
  then ${heartbeatRuns.resultJson} - 'personStop'
  else jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt}', ${interrupt()} || jsonb_build_object('state', 'no_turn', 'settledAt', clock_timestamp())) end`;

/** null: the owner could not confirm the interrupt, the routed form of a
 * failed local interrupt; undefined: still pending. */
function outcome(command: Interrupt) {
  if (command.state === "acknowledged") return { turnId: command.turnId };
  if (command.state === "no_turn") return "no_turn" as const;
  if (command.state !== "pending") return null;
}

/** The attempt it replaces stays readable as `superseded` for that press's waiter. */
async function createInterrupt(tx: Tx, companyId: string, runId: string, turnId: string, replaced?: Interrupt | null) {
  const intent: Interrupt = { companyId, turnId, attemptId: randomUUID(), state: "pending" };
  const result = replaced ? sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,superseded}', ${JSON.stringify(replaced)}::jsonb)` : sql`${heartbeatRuns.resultJson}`;
  await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${result}, '{personStop,interrupt}', ${JSON.stringify(intent)}::jsonb)` })
    .where(scope(companyId, runId));
  await notifyNativeCommand(tx, topic, runId);
  return intent;
}

/** Durable evidence settles an attempt that was never sent to the provider
 * once no interrupt can change it: its turn ended on its own, or the run
 * finished, and no turn.interrupted names it. Safe for any process; an owner's
 * claim and this race on the same pending, unsent attempt. */
export async function settleOvertakenPersonStop(tx: Tx, companyId: string, runId: string, command?: Interrupt) {
  const settled = await tx.update(heartbeatRuns).set({ resultJson: missed }).where(and(scope(companyId, runId),
    sql`${interrupt()}->>'state' = 'pending' and ${interrupt()}->>'dispatchedAt' is null`, command ? attempt(command) : undefined,
    sql`not ${turnEnded(["turn.interrupted"])}`,
    or(sql`${heartbeatRuns.status} not in ('running', 'queued')`, turnEnded(["turn.completed", "turn.failed", "turn.cancelled"])),
  )).returning({ id: heartbeatRuns.id });
  if (settled.length) await notifyNativeCommand(tx, topic, runId);
  return settled.length > 0;
}

/** As the route marks a press: an existing mark keeps its own press. */
const markPress = (tx: Tx, companyId: string, runId: string, press: Press) => tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('personStop',
  ${JSON.stringify({ requestedAt: press.pressedAt, userId: press.userId })}::jsonb || coalesce(${heartbeatRuns.resultJson}->'personStop', '{}'::jsonb))` })
  .where(and(scope(companyId, runId), eq(heartbeatRuns.status, "running")));

/** A person's press starts a new attempt for the live turn when the last one
 * was settled without an acknowledgement for it. Hold loops only read. */
export async function requestPersonStopInterrupt(db: Db, companyId: string, runId: string, input: { press?: Press } = {}) {
  const runScope = scope(companyId, runId);
  const command = await db.transaction(async tx => {
    const [run] = await tx.select({ status: heartbeatRuns.status, command: interrupt() }).from(heartbeatRuns)
      .where(and(runScope, sql`${heartbeatRuns.resultJson} #>> '{personStop,requestedAt}' is not null`)).for("no key update");
    if (!run) return null;
    const saved = run.command ?? null;
    const liveTurn = async () => run.status === "running" ? readActiveNativeTurn(tx, companyId, runId) : null;
    if (saved?.state === "pending" && await settleOvertakenPersonStop(tx, companyId, runId, saved)) {
      // That attempt's turn ended before it was sent, so its press missed and
      // its mark went. This press, on a newer live turn, is marked and bound
      // as a new attempt in the same transaction.
      const turnId = input.press ? await liveTurn() : null;
      if (!input.press || !turnId) return null;
      await markPress(tx, companyId, runId, input.press);
      return createInterrupt(tx, companyId, runId, turnId, { ...saved, state: "no_turn" });
    }
    if (saved?.state === "pending" || (saved && !input.press)) return saved;
    const turnId = await liveTurn();
    if (!turnId || (saved?.state === "acknowledged" && saved.turnId === turnId)) return saved;
    return createInterrupt(tx, companyId, runId, turnId, saved);
  });
  if (!command) return "no_turn" as const;
  const settled = outcome(command);
  if (settled !== undefined) return settled;
  const pending = new Error("person_stop_interrupt_pending");
  try {
    return await waitForNativeCommandAck(db, topic, runId, 20_000, () => pending, async () => {
      const [row] = await db.select({ stop: sql<{ interrupt?: Interrupt; superseded?: Interrupt } | null>`${heartbeatRuns.resultJson}->'personStop'` })
        .from(heartbeatRuns).where(runScope);
      // Each press reads its own attempt. A missed one was settled by removing its mark.
      const own = [row?.stop?.interrupt, row?.stop?.superseded].find(saved => saved?.attemptId === command.attemptId && saved?.turnId === command.turnId);
      return own ? outcome(own) : "no_turn" as const;
    });
  } catch (error) {
    if (error === pending) return "pending" as const;
    throw error;
  }
}

/** The owner binds a durable held Stop (pressed before the turn was published)
 * once a turn is live; the accepting API may be gone. */
async function bindHeldPersonStop(db: Db, companyId: string, runId: string) {
  return db.transaction(async tx => {
    const [run] = await tx.select({ command: interrupt() }).from(heartbeatRuns).where(and(scope(companyId, runId), eq(heartbeatRuns.status, "running"),
      sql`${heartbeatRuns.resultJson}->'personStopHeld' is not null and ${heartbeatRuns.resultJson} #>> '{personStop,requestedAt}' is not null`))
      .for("no key update");
    if (!run) return null;
    if (run.command) return run.command;
    const turnId = await readActiveNativeTurn(tx, companyId, runId);
    return turnId ? createInterrupt(tx, companyId, runId, turnId) : "waiting" as const;
  });
}

const owns = (tx: Tx, input: Delivery) => tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
  eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.companyId, input.companyId),
  eq(nativeRunFinalizations.controllerBootId, input.owner.bootId), eq(nativeRunFinalizations.controllerGeneration, input.owner.generation),
  gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`)))
  .for("share").then(rows => rows.length > 0);
type Delivery = { companyId: string; runId: string; issueId: string; agentId: string; command: Interrupt; owner: Owner };

/** Record the attempt as sent by this controller generation (coordinator -> run). */
function claimPersonStopAttempt(db: Db, input: Delivery) {
  return db.transaction(async tx => {
    if (!await owns(tx, input)) return false;
    const claimed = await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt}',
      ${interrupt()} || jsonb_build_object('dispatchedAt', clock_timestamp(), 'ownerBootId', ${input.owner.bootId}::text, 'ownerGeneration', ${input.owner.generation}::int))` })
      .where(and(scope(input.companyId, input.runId), sql`${interrupt()}->>'state' = 'pending'`, attempt(input.command))).returning({ id: heartbeatRuns.id });
    return claimed.length > 0;
  });
}

/** Settle one attempt only while this controller generation still owns the run
 * (issue -> coordinator -> run, as other owner writes lock). An acknowledgement
 * returns the person's queued input in the same transaction. */
async function settlePersonStopAttempt(db: Db, input: Delivery, state: Interrupt["state"]) {
  const { companyId, runId, command, owner } = input;
  return db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, companyId))).for("no key update");
    if (!await owns(tx, input)) return false;
    // An unconfirmed interrupt owes the run cancellation a single server's
    // Stop falls back to. It is recorded here, with the result, so it does not
    // depend on the API process that accepted the press.
    const [settled] = await tx.update(heartbeatRuns).set({ resultJson: state === "no_turn" ? missed : sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt}',
      ${interrupt()} || jsonb_build_object('state', ${state}::text, 'ownerBootId', ${owner.bootId}::text, 'ownerGeneration', ${owner.generation}::int, 'settledAt', clock_timestamp())
      || ${state === "unconfirmed" ? sql`'{"fallback":"cancel_run"}'::jsonb` : sql`'{}'::jsonb`})` })
      .where(and(scope(companyId, runId), sql`${interrupt()}->>'state' = 'pending'`, attempt(command))).returning({ result: heartbeatRuns.resultJson });
    if (!settled) return false;
    const stop = settled.result?.personStop as { userId?: unknown; requestedAt?: unknown } | undefined;
    if (state === "acknowledged" && typeof stop?.userId === "string" && typeof stop.requestedAt === "string") {
      await returnQueuedStopInput(tx, { id: runId, companyId, agentId: input.agentId, issueId: input.issueId }, { userId: stop.userId, pressedAt: stop.requestedAt });
    }
    await notifyNativeCommand(tx, topic, runId);
    return true;
  });
}

/** The owner carries out the owed cancellation as the route's Stop does, then
 * marks it requested for this attempt. A failure leaves it owed for a later scan. */
async function cancelUnconfirmedPersonStop(db: Db, cancellation: PersonStopRunCancellation, input: Delivery) {
  const [current] = await db.select({ userId: sql<string | null>`${heartbeatRuns.resultJson} #>> '{personStop,userId}'` }).from(heartbeatRuns)
    .where(and(scope(input.companyId, input.runId), sql`${interrupt()}->>'state' = 'unconfirmed' and ${interrupt()}->>'fallback' = 'cancel_run'`, attempt(input.command)));
  if (!current) return true;
  try {
    const run = await cancellation.cancelRun(input.runId, "Cancelled by a board operator", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: current.userId },
    });
    if (run && (run.status === "cancelled" || run.resultJson?.executionCancellation)) {
      await logActivity(db, { companyId: run.companyId, actorType: "user", actorId: current.userId ?? "board", action: "heartbeat.cancelled",
        entityType: "heartbeat_run", entityId: run.id, details: { agentId: run.agentId } });
    }
  } catch (error) {
    logger.warn({ error, runId: input.runId }, "person Stop could not cancel the run after an unconfirmed interrupt");
    return false;
  }
  await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt,fallback}', '"cancel_requested"'::jsonb)` })
    .where(and(scope(input.companyId, input.runId), sql`${interrupt()}->>'fallback' = 'cancel_run'`, attempt(input.command)));
  return true;
}

async function deliverPersonStopInterrupt(db: Db, input: Delivery): Promise<"unconfirmed" | undefined> {
  const { companyId, runId, command } = input;
  if (await db.transaction(tx => settleOvertakenPersonStop(tx, companyId, runId, command))) return;
  // A turn.interrupted for this turn is the provider's own record that the
  // interrupt landed, for example before a predecessor could settle it.
  const [interrupted] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.interrupted"),
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${command.turnId}`)).limit(1);
  if (interrupted) { await settlePersonStopAttempt(db, input, "acknowledged"); return; }
  const { interruptAttachedPersonTurn } = await import("./native-session-executor.js");
  const claimFailures: unknown[] = [];
  const claim = () => claimPersonStopAttempt(db, input).catch(error => { claimFailures.push(error); return false; });
  const result = await interruptAttachedPersonTurn(runId, command.turnId, claim).catch(() => null);
  if (claimFailures.length) throw claimFailures[0];
  if (result === undefined) return;
  // No live turn means this call sent nothing. A predecessor that sent this
  // attempt may still have stopped the turn, so that case stays unconfirmed.
  const state = result === "no_turn" ? command.dispatchedAt ? "unconfirmed" : "no_turn" : result ? "acknowledged" : "unconfirmed";
  if (await settlePersonStopAttempt(db, input, state) && state === "unconfirmed") return state;
}

/** Owner side: pending attempts, held Stops and owed run cancellations for
 * this controller's live executions, including runs that finished before their
 * attempt was read. Returns whether any of them needs another scan. */
export async function deliverOwnedPersonStops(db: Db, runIds: string[], bootId: string, signal: AbortSignal,
  cancellation?: PersonStopRunCancellation) {
  const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    issueId: nativeRunFinalizations.issueId, generation: nativeRunFinalizations.controllerGeneration, command: interrupt() })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
      inArray(heartbeatRuns.id, runIds), eq(nativeRunFinalizations.controllerBootId, bootId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
      or(sql`${interrupt()}->>'state' = 'pending' and ${interrupt()}->>'companyId' = ${heartbeatRuns.companyId}::text`,
        cancellation ? sql`${interrupt()}->>'state' = 'unconfirmed' and ${interrupt()}->>'fallback' = 'cancel_run'` : undefined,
        and(eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'personStopHeld' is not null
          and ${heartbeatRuns.resultJson} #>> '{personStop,requestedAt}' is not null and ${interrupt()} is null`)),
    ));
  let again = false;
  for (const row of rows) {
    signal.throwIfAborted();
    if (!activeNativeExecutionRunIds.has(row.id)) continue;
    const command = row.command ?? await bindHeldPersonStop(db, row.companyId, row.id);
    if (command === "waiting") { again = true; continue; }
    if (!command) continue;
    const input = { companyId: row.companyId, runId: row.id, issueId: row.issueId, agentId: row.agentId, command,
      owner: { bootId, generation: row.generation } };
    const owed = command.state === "pending" ? await deliverPersonStopInterrupt(db, input) === "unconfirmed" : command.state === "unconfirmed";
    if (owed && cancellation && !await cancelUnconfirmedPersonStop(db, cancellation, input)) again = true;
  }
  return again;
}
