import { latestPress, stopPress } from "../person-stop-clock.js";
import { createHash, randomUUID } from "node:crypto";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, personStopReceipts, type Db } from "@paperclipai/db";
import { and, asc, eq, gt, inArray, or, sql } from "drizzle-orm";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { lockQueuedStopWakes, recordRetirementRetryStop, returnQueuedStopInput, settleStartupStop } from "../person-stop-before-turn.js";
import { logActivity } from "../activity-log.js";
import type { heartbeatService } from "../heartbeat.js";
import { logger } from "../../middleware/logger.js";
import { activeNativeExecutionRunIds } from "./native-active-runs.js";
import { cancellationIntentId } from "./native-cancellation-request.js";
import { readTurnEnding } from "./native-pause-turn-delivery.js";
import { lockNativeCommandOwner, nativeCommandOwnerLive, notifyNativeCommand, readActiveNativeTurn, waitForNativeCommandAck,
  type NativeCommandOwnerTarget } from "./native-command-delivery.js";

/** Fork: runs whose held Stop this process waits for itself (routes/agents.ts, a server of its own). Their Stop goes to the provider from there. It
 * is never taken out: the mark of a held Stop stays on the run, and a second delivery would interrupt the turn twice. */
export const personStopsHeldHere = new Set<string>();

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Run = typeof heartbeatRuns.$inferSelect;
/** One interrupt of one turn. Presses on that turn share it; it changes only through its own guarded step. */
type Attempt = { companyId: string; turnId: string; attemptId: string; state: "pending" | "acknowledged" | "no_turn" | "unconfirmed";
  dispatchedAt?: string; ownerBootId?: string; ownerGeneration?: number; settledAt?: string; fallback?: "cancel_run" | "cancel_requested";
  /** The one request identity the owed run cancellation is made under, chosen when the debt is recorded. */
  cancel?: { requestId: string; userId: string | null; admittedBy?: { bootId: string; generation: number } } };
/** One person's press, with its own id, user, time and request id. A turn press is answered by its own attempt only. */
type Press = { pressId: string; userId: string | null; pressedAt: string; requestId: string | null;
  target: "turn" | "hold" | "no_op" | "startup" | "finalization"; attemptId: string | null };
/** The run-level mark every reader of a Stop checks; `interrupt` shows the newest attempt. */
type Stop = Record<string, unknown> & { requestedAt?: string; userId?: string | null; interrupt?: Attempt; returned?: unknown };
type Records = { mark: Stop | null; attempts: Attempt[]; presses: Press[] };
type Owned = NativeCommandOwnerTarget & { issueId: string; agentId: string };
/** The run cancellation a single server's Stop falls back to when its interrupt fails. */
export type PersonStopRunCancellation = Pick<ReturnType<typeof heartbeatService>, "cancelRun">;
export type PersonStopAdmission = { kind: "turn"; pressId: string; attemptId: string; turnId: string; state: Attempt["state"] }
  | { kind: "hold"; pressId: string } | { kind: "no_op" } | { kind: "startup"; run: Run }
  | { kind: "retirement_retry_stopped"; run: Run } | { kind: "finalization"; pressId: string };
const topic = DELIVERY_QUEUES.nativeCancellation;
const endedTurn = ["turn.completed", "turn.failed", "turn.cancelled"];
const scope = (companyId: string, runId: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const now = () => new Date().toISOString();

/** The id a record written without one is read under: the same in every scan and every process. */
function derivedId(...parts: string[]) {
  const hash = createHash("sha256").update(parts.join(":")).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-5${hash.slice(13, 16)}-${(8 | (parseInt(hash[16], 16) & 3)).toString(16)}${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

/** Each record once, by its id; the first form that holds it wins. */
function byId<T>(key: "attemptId" | "pressId", ...forms: unknown[]): T[] {
  const seen = new Set<string>();
  return forms.flatMap(form => Array.isArray(form) ? form : []).filter(entry => {
    const id = object(entry)[key];
    if (typeof id !== "string" || seen.has(id)) return false;
    seen.add(id);
    return true;
  }) as T[];
}

/** The run's Stop records live in two arrays beside the mark and are never removed. Each earlier form
 * is read as more records: the arrays #468 kept inside the mark, and before them the mark's interrupt
 * as an attempt and the mark as the press that made it, a hold when kept as personStopHeld with no
 * interrupt. #361 wrote the interrupt without an id; it is read under one derived from the run and its
 * turn, and the next write keeps it. A press whose outcome that form does not say keeps its mark. */
function readRecords(result: unknown, runId: string): Records {
  const run = object(result), held = run.personStopHeld && !(run.personStop as Stop | undefined)?.interrupt ? object(run.personStopHeld) : null;
  const mark = run.personStop && typeof run.personStop === "object" && !Array.isArray(run.personStop) ? run.personStop as Stop : null;
  const interrupt = mark?.interrupt && typeof mark.interrupt.attemptId !== "string" && typeof mark.interrupt.turnId === "string"
    ? { ...mark.interrupt, attemptId: derivedId("person-stop-attempt", runId, mark.interrupt.turnId) } : mark?.interrupt;
  const attempts = byId<Attempt>("attemptId", run.personStopAttempts, mark?.attempts, interrupt ? [interrupt] : []);
  const presses = Array.isArray(run.personStopPresses) || Array.isArray(mark?.presses) ? byId<Press>("pressId", run.personStopPresses, mark?.presses)
    : mark?.requestedAt !== undefined ? [{ pressId: derivedId("person-stop-press", runId, String(mark.requestedAt)), requestId: null,
      userId: typeof held?.userId === "string" ? held.userId : typeof mark.userId === "string" ? mark.userId : null,
      pressedAt: typeof held?.pressedAt === "string" ? held.pressedAt : mark.requestedAt,
      target: held ? "hold" as const : "turn" as const, attemptId: interrupt?.attemptId ?? null }] : [];
  return { mark, attempts, presses };
}

function holdsStop(press: Press, attempts: Attempt[]) {
  if (press.target === "finalization") return true;
  if (press.target !== "turn" && press.target !== "hold") return false;
  return attempts.find(attempt => attempt.attemptId === press.attemptId)?.state !== "no_turn";
}

/** The run mark names only the first person. Read all effective presses on the locked run,
 * including those that joined the same interrupt. A missed press takes no input. */
export function effectivePersonStopPresses(run: Pick<Run, "id" | "resultJson">) {
  const { mark, presses, attempts } = readRecords(run.resultJson, run.id);
  const effective: { userId: string | null; pressedAt: string }[] = presses.filter(press => press.target === "startup" || holdsStop(press, attempts));
  // Empty or unreadable arrays must not hide the original user's cutoff. A recorded
  // miss still stands. Never apply the first user's clock to another user's press.
  if (mark?.userId && mark.requestedAt && mark.interrupt?.state !== "no_turn" &&
      !presses.some(press => press.userId === mark.userId && (press.target === "turn" || press.target === "hold" ||
        press.target === "startup" || press.target === "finalization"))) {
    effective.push({ userId: mark.userId, pressedAt: mark.requestedAt });
  }
  const last = stopPress(run.resultJson, false);
  const lastUser = mark?.lastUserId;
  if (last && typeof lastUser === "string" && !effective.some(p => p.userId === lastUser && p.pressedAt === last))
    effective.push({ userId: lastUser, pressedAt: last });
  // Local repeats after the run settled have no routed attempt. The first
  // and last users can be the same person, with another Stop in between.
  for (const [userId, pressedAt] of Object.entries(object(mark?.byUser))) {
    if (userId && typeof pressedAt === "string" && Number.isFinite(Date.parse(pressedAt))
        && !effective.some(p => p.userId === userId && p.pressedAt === pressedAt)) effective.push({ userId, pressedAt });
  }
  return effective.map(press => press.userId === mark?.userId && mark?.requestedAt && !Number.isFinite(Date.parse(press.pressedAt))
    ? { userId: press.userId, pressedAt: mark.requestedAt } : press);
}

/** Fork: when a person last pressed Stop on this run, of the presses that took effect. Read from the row itself: the run that a caller holds can be a
 * shortened one without the presses, and its mark keeps only the first. Null without such a press, or when its time is not readable. */
export async function lastPersonStopPressAt(db: Db, run: { companyId: string; id: string }): Promise<string | null> {
  const [row] = await db.select({ resultJson: sql<Run["resultJson"]>`(select jsonb_object_agg(key, value) from jsonb_each(${heartbeatRuns.resultJson})
    where key in ('personStop', 'personStopHeld', 'personStopPresses', 'personStopAttempts'))` }).from(heartbeatRuns)
    .where(and(scope(run.companyId, run.id), sql`jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'`));
  return row ? latestPress(stopPress(row.resultJson, false), ...effectivePersonStopPresses({ id: run.id, resultJson: row.resultJson }).map(press => press.pressedAt)) ?? null : null;
}

/** Both forms of a live Stop: a local route's claim, or a routed press
 * awaiting a turn or the answer to its interrupt. No wall-clock arithmetic. */
export function personStopPending(run: Pick<Run, "id" | "resultJson">) {
  const { mark, presses, attempts } = readRecords(run.resultJson, run.id);
  return (Array.isArray(mark?.pending) && mark.pending.length > 0)
    || attempts.some(attempt => attempt.state === "pending")
    || presses.some(press => press.target === "hold" && !press.attemptId);
}

/** The owner could not confirm a Stop's interrupt and cancels the run itself. */
export const personStopUnconfirmed = (run: Pick<Run, "id" | "resultJson">) =>
  readRecords(run.resultJson, run.id).attempts.some(attempt => attempt.state === "unconfirmed");

/** The mark stays while a press can still stop, has stopped or owes a cancellation. When every press
 * missed, it goes, as the route's unmark makes a missed Stop a no-op, unless it carries a receipt. */
function keptMark(result: unknown, { mark, attempts, presses }: Records): Stop | null {
  if (!mark) return null;
  const holds = presses.length ? presses.some(press => holdsStop(press, attempts)) : attempts.some(attempt => attempt.state !== "no_turn");
  if (!holds && !object(result).startupCancellation && !mark.returned) return null;
  // Records #468 kept inside the mark now live in the two arrays, under the same ids.
  const kept: Stop = { ...mark, ...(attempts.length ? { interrupt: attempts[attempts.length - 1] } : {}) };
  delete kept.presses;
  delete kept.attempts;
  return kept;
}

async function writeRecords(tx: Tx, companyId: string, runId: string, result: unknown, records: Records) {
  const mark = keptMark(result, records);
  if (mark) {
    // A pending attempt can still miss. Only a settled interrupt, startup, hold
    // or accepted cancellation may advance the cutoff; never a late no-op.
    const counted = records.presses.filter(press => {
      if (press.target === "startup" || press.target === "hold" && !press.attemptId) return true;
      if (press.target !== "turn" && press.target !== "hold") return false;
      const attempt = records.attempts.find(item => item.attemptId === press.attemptId);
      return attempt?.state === "acknowledged" || attempt?.fallback === "cancel_requested";
    });
    const last = latestPress(stopPress({ personStop: mark }, false), ...counted.map(p => p.pressedAt));
    const press = counted.find(p => p.pressedAt === last);
    if (press) { mark.lastPressedAt = last; mark.lastUserId = press.userId; }
    const times = new Map(Object.entries(object(mark.byUser)));
    for (const p of counted) if (p.userId) {
      const seen = times.get(p.userId);
      times.set(p.userId, latestPress(typeof seen === "string" ? seen : null, p.pressedAt));
    }
    if (times.size) mark.byUser = Object.fromEntries(times);
  }
  await tx.update(heartbeatRuns).set({ resultJson: sql`(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) - 'personStop') || ${JSON.stringify({
    personStopPresses: records.presses, personStopAttempts: records.attempts, ...(mark ? { personStop: mark } : {}) })}::jsonb` })
    .where(scope(companyId, runId));
  await notifyNativeCommand(tx, topic, runId);
}

/** Pending attempts never sent whose turn ended on its own (no turn.interrupted), or whose run ended,
 * from stored events. Such an attempt cannot change any more. */
async function overtaken(tx: Tx, run: { companyId: string; id: string; status: string }, attempts: Attempt[]) {
  const unsent = attempts.filter(attempt => attempt.state === "pending" && !attempt.dispatchedAt);
  if (!unsent.length) return new Set<string>();
  const turnId = sql<string>`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'`;
  const events = await tx.select({ turnId, type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, [...endedTurn, "turn.interrupted"]), inArray(turnId, unsent.map(attempt => attempt.turnId))));
  const interrupted = new Set(events.filter(event => event.type === "turn.interrupted").map(event => event.turnId));
  const ended = new Set(events.filter(event => event.type !== "turn.interrupted").map(event => event.turnId));
  return new Set(unsent.filter(attempt => !interrupted.has(attempt.turnId) && (run.status !== "running" || ended.has(attempt.turnId)))
    .map(attempt => attempt.attemptId));
}

/** Durable evidence settles an unsent attempt that no interrupt can change any more. Safe for any
 * process: it takes the run row lock and names each attempt it settles. */
export async function settleOvertakenPersonStop(tx: Tx, companyId: string, runId: string, only?: { attemptId: string }) {
  const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status,
    resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(scope(companyId, runId)).for("no key update");
  if (!run) return false;
  const records = readRecords(run.resultJson, runId);
  const missed = await overtaken(tx, run, records.attempts.filter(attempt => !only || attempt.attemptId === only.attemptId));
  if (!missed.size) return false;
  const attempts = records.attempts.map(attempt => missed.has(attempt.attemptId) ? { ...attempt, state: "no_turn" as const, settledAt: now() } : attempt);
  await writeRecords(tx, companyId, runId, run.resultJson, { ...records, attempts });
  return true;
}

export async function admitPersonStop(db: Db, existing: Run, input: { pressedAt: string; userId: string | null; requestId: string | null },
  checkFinalization?: (run: Run, tx: Tx) => Promise<void>) {
  const issueId = existing.nativeIssueId ?? existing.issueId ?? object(existing.contextSnapshot).issueId;
  return db.transaction(async (tx): Promise<PersonStopAdmission> => {
    const [task] = typeof issueId === "string" ? await tx.select({ id: issues.id, executionRunId: issues.executionRunId, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, existing.companyId))).for("no key update") : [];
    // Issue, then its queued wakes, then the run: a hand-back below never waits for a wake while it holds the run.
    const lockedWakeIds = typeof issueId === "string" ? await lockQueuedStopWakes(tx, { companyId: existing.companyId, agentId: existing.agentId, issueId }) : [];
    const [run] = await tx.select().from(heartbeatRuns).where(scope(existing.companyId, existing.id)).for("no key update");
    if (!run || run.status !== "running") {
      // The route may have seen the run before the earlier Stop finished.
      if (run?.status === "cancelled" && run.resultJson?.personStop && !input.requestId)
        await settleStartupStop(tx as unknown as Db, run, input, lockedWakeIds);
      const stoppedRetry = run && !input.requestId ? await recordRetirementRetryStop(tx, task, run, input) : null;
      // Fork: the turn's end was saved while this Stop waited for the run. The receipt says that a person pressed.
      if (run?.status === "cancelled") await tx.insert(personStopReceipts).values({ runId: run.id })
        .onConflictDoNothing({ target: personStopReceipts.runId });
      return stoppedRetry ? { kind: "retirement_retry_stopped", run: stoppedRetry } : { kind: "no_op" };
    }
    const records = readRecords(run.resultJson, run.id), presses = records.presses;
    if (input.requestId && presses.some(p => p.requestId === input.requestId && p.userId === input.userId))
      return { kind: "no_op" };
    let attempts = records.attempts;
    const missed = await overtaken(tx, run, attempts);
    attempts = attempts.map(attempt => missed.has(attempt.attemptId) ? { ...attempt, state: "no_turn" as const, settledAt: now() } : attempt);
    const press = { pressId: randomUUID(), userId: input.userId, pressedAt: input.pressedAt, requestId: input.requestId };
    // An existing mark keeps its first press, as the route's mark does.
    const mark: Stop = records.mark?.requestedAt !== undefined ? records.mark : { ...records.mark, requestedAt: input.pressedAt, userId: input.userId };
    const turnId = run.runtimeMode === "native" ? await readActiveNativeTurn(tx, run.companyId, run.id) : null;
    if (turnId) {
      const joined = attempts.findLast(saved => saved.turnId === turnId && (saved.state === "pending" || saved.state === "acknowledged"));
      const attempt: Attempt = joined ?? { companyId: run.companyId, turnId, attemptId: randomUUID(), state: "pending" };
      if (!joined) attempts = [...attempts, attempt];
      await writeRecords(tx, run.companyId, run.id, run.resultJson, { mark, attempts, presses: [...presses, { ...press, target: "turn", attemptId: attempt.attemptId }] });
      // The receipt of an acknowledged attempt has already handed back the queued messages of the presses
      // it had; a press that joins it later hands back its own here, up to its own press time.
      if (joined?.state === "acknowledged" && typeof issueId === "string" && input.userId) await returnQueuedStopInput(tx, { id: run.id,
        companyId: run.companyId, agentId: run.agentId, issueId }, { userId: input.userId, pressedAt: input.pressedAt }, { cutoff: "press", lockedWakeIds });
      return { kind: "turn", pressId: press.pressId, attemptId: attempt.attemptId, turnId, state: attempt.state };
    }
    const [ended] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id),
      inArray(heartbeatRunEvents.eventType, [...endedTurn, "turn.interrupted"]))).limit(1);
    const [finishing] = await tx.select({ resultId: nativeRunFinalizations.resultId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
    if (finishing?.resultId) {
      await checkFinalization?.(run, tx);
      // Fork: as the route's mark does, say that the first press found the answer already accepted.
      const confirmed: Stop = { ...mark, ...(records.mark?.requestedAt === undefined ? { afterResult: true } : {}) };
      delete confirmed.pending;
      delete confirmed.deferred;
      await writeRecords(tx, run.companyId, run.id, run.resultJson, { mark: confirmed, attempts,
        presses: [...presses, { ...press, target: "finalization", attemptId: null }] });
      // The accepted result stands. A later Stop still returns the sender's
      // unread messages under the same task, wake and run locks.
      if (input.userId && task?.assigneeAgentId === run.agentId && (!task.executionRunId || task.executionRunId === run.id)) {
        await returnQueuedStopInput(tx, { id: run.id, companyId: run.companyId, agentId: run.agentId, issueId: task.id },
          { userId: input.userId, pressedAt: input.pressedAt }, { cutoff: "press", lockedWakeIds });
      }
      return { kind: "finalization", pressId: press.pressId };
    }
    if (!ended) {
      // Before the first provider turn, Stop returns the prompt instead of delivering it.
      const settled = await settleStartupStop(tx as unknown as Db, run, input, lockedWakeIds);
      if (settled) {
        await writeRecords(tx, run.companyId, run.id, settled.resultJson, { mark: readRecords(settled.resultJson, run.id).mark, attempts,
          presses: [...presses, { ...press, target: "startup", attemptId: null }] });
        if (typeof issueId === "string" && input.userId) await returnQueuedStopInput(tx, { id: run.id, companyId: run.companyId,
          agentId: run.agentId, issueId }, { userId: input.userId, pressedAt: input.pressedAt }, { lockedWakeIds });
        return { kind: "startup", run: settled };
      }
      // Dispatch is reserved and no turn is published yet: hold for the first turn.
      await writeRecords(tx, run.companyId, run.id, run.resultJson, { mark, attempts, presses: [...presses, { ...press, target: "hold", attemptId: null }] });
      await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('personStopHeld',
        coalesce(${heartbeatRuns.resultJson} -> 'personStopHeld', ${JSON.stringify({ pressedAt: input.pressedAt, userId: input.userId })}::jsonb))` })
        .where(scope(run.companyId, run.id));
      return { kind: "hold", pressId: press.pressId };
    }
    await writeRecords(tx, run.companyId, run.id, run.resultJson, { mark: records.mark, attempts, presses: [...presses, { ...press, target: "no_op", attemptId: null }] });
    await tx.insert(personStopReceipts).values({ runId: run.id })
      .onConflictDoNothing({ target: personStopReceipts.runId });
    return { kind: "no_op" };
  });
}

/** null: the owner could not confirm the interrupt, the routed form of a failed local interrupt;
 * undefined: still pending. */
function outcome(attempt: Attempt) {
  if (attempt.state === "acknowledged") return { turnId: attempt.turnId };
  if (attempt.state === "no_turn") return "no_turn" as const;
  if (attempt.state !== "pending") return null;
}

/** A turn press is answered from its own attempt only. An unconfirmed attempt answers only once its run
 * cancellation is recorded (or the run is cancelled): until then the press is pending, not done. */
export async function answerPersonStop(db: Db, companyId: string, runId: string, admitted: { attemptId: string; turnId: string; state: Attempt["state"] }) {
  const settled = outcome({ ...admitted, companyId });
  if (settled !== undefined) return settled;
  const pending = new Error("person_stop_interrupt_pending");
  const read = async () => {
    const [row] = await db.select({ result: heartbeatRuns.resultJson, status: heartbeatRuns.status }).from(heartbeatRuns).where(scope(companyId, runId));
    const own = readRecords(row?.result, runId).attempts.find(attempt => attempt.attemptId === admitted.attemptId && attempt.turnId === admitted.turnId);
    if (own?.state === "unconfirmed" && own.fallback !== "cancel_requested" && row?.status !== "cancelled") return undefined;
    return own ? outcome(own) : "no_turn" as const;
  };
  try {
    return await waitForNativeCommandAck(db, topic, runId, 20_000, () => pending, read);
  } catch (error) {
    if (error !== pending) throw error;
    // The run can be cancelled without a notice on this topic: answer from its last stored state.
    const last = await read();
    return last === undefined ? "pending" as const : last;
  }
}

/** An owner write: coordinator, then issue, then run; the lease after every lock; then one change of
 * the named attempt in its expected state. Refused, it writes nothing and the attempt stays as it is.
 * A step whose `settled` fact holds on the locked run, a fact that cannot change back, needs no lease. */
async function changeOwnedAttempt(db: Db, target: Owned, attemptId: string, expected: (attempt: Attempt) => boolean,
  change: (attempt: Attempt, presses: Press[]) => Attempt, after?: (tx: Tx, run: Run, presses: Press[], lockedWakeIds: string[]) => Promise<void>,
  settled?: (run: Run) => boolean, lockWakes?: true) {
  const refused = new Error("person_stop_owner_refused");
  return db.transaction(async tx => {
    const owned = await lockNativeCommandOwner(tx, target);
    if (!owned && !settled) return null;
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, target.issueId), eq(issues.companyId, target.companyId))).for("no key update");
    const lockedWakeIds = lockWakes ? await lockQueuedStopWakes(tx, target) : [];
    const [run] = await tx.select().from(heartbeatRuns).where(scope(target.companyId, target.runId)).for("no key update");
    if (!run || !(settled?.(run) || owned && await nativeCommandOwnerLive(tx, target))) return null;
    const records = readRecords(run.resultJson, target.runId);
    const current = records.attempts.find(attempt => attempt.attemptId === attemptId);
    if (!current || !expected(current)) return null;
    const own = records.presses.filter(press => press.attemptId === attemptId), changed = change(current, own);
    await writeRecords(tx, target.companyId, target.runId, run.resultJson,
      { ...records, attempts: records.attempts.map(attempt => attempt === current ? changed : attempt) });
    await after?.(tx, run, own, lockedWakeIds);
    // The callback can wait for more locks (a wake another writer holds): the lease again after them.
    if (after && !settled?.(run) && !await nativeCommandOwnerLive(tx, target)) throw refused;
    return changed;
  }).catch(error => { if (error === refused) return null; throw error; });
}

async function settlePersonStopAttempt(db: Db, target: Owned, attempt: Attempt, state: Attempt["state"]) {
  const { owner } = target;
  return changeOwnedAttempt(db, target, attempt.attemptId, saved => saved.state === "pending", (saved, presses) => {
    // An unconfirmed interrupt owes the run cancellation a single server's Stop falls back to, under one
    // request identity: the first of its presses that sent one, otherwise a new one for its first press.
    const canonical = presses.find(press => press.requestId) ?? presses[0];
    return { ...saved, state, ownerBootId: owner.bootId, ownerGeneration: owner.generation, settledAt: now(),
      ...(state === "unconfirmed" ? { fallback: "cancel_run" as const,
        cancel: { requestId: canonical?.requestId ?? randomUUID(), userId: canonical?.userId ?? null } } : {}) };
  }, state !== "acknowledged" ? undefined : async (tx, run, presses, lockedWakeIds) => {
    // Each press hands back its own person's queued messages, up to its own press time.
    for (const press of presses) if (press.userId) await returnQueuedStopInput(tx, { id: run.id, companyId: run.companyId,
      agentId: run.agentId, issueId: target.issueId }, { userId: press.userId, pressedAt: press.pressedAt }, { cutoff: "press", lockedWakeIds });
  }, undefined, state === "acknowledged" ? true : undefined);
}

/** The owner carries out the owed cancellation as the route's Stop does. The cancel is admitted by
 * this generation for this exact debt; it is paid only when the run comes back cancelled, or cancelling
 * under the debt's own request id, and the receipt and its audit entry commit together. They need the
 * owner check, unless the run is cancelled under this debt's request id with that id's cancel intent:
 * that cannot change back, and the cancel itself may have released the lease. Anything else leaves it
 * owed for a later scan or the next owner, under the same identity. */
async function payOwedCancellation(db: Db, cancellation: PersonStopRunCancellation, target: Owned, attempt: Attempt) {
  let personStopPressedAt: string | undefined;
  const admitted = await changeOwnedAttempt(db, target, attempt.attemptId, saved => saved.fallback === "cancel_run",
    (saved, presses) => {
      // An owner may pay this debt much later. Use the last press of this attempt, not its payment time.
      personStopPressedAt = latestPress(...presses.map(press => press.pressedAt));
      return { ...saved, cancel: { ...(saved.cancel ?? { requestId: randomUUID(), userId: null }), admittedBy: target.owner } };
    });
  if (!admitted?.cancel) return false;
  const { requestId, userId } = admitted.cancel;
  let run: Awaited<ReturnType<PersonStopRunCancellation["cancelRun"]>>;
  try {
    run = await cancellation.cancelRun(target.runId, "Cancelled by a board operator", { cancellationRequestId: requestId,
      cancellationRequestedByUserId: userId, personStopPressedAt, resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
  } catch (error) {
    logger.warn({ error, runId: target.runId }, "person Stop could not cancel the run after an unconfirmed interrupt");
    return false;
  }
  const result = object(run?.resultJson);
  if (!run || (run.status !== "cancelled" && object(result.nativeCancellation).intentId !== cancellationIntentId(requestId)
    && object(result.startupCancellation).cancellationRequestId !== requestId)) return false;
  return Boolean(await changeOwnedAttempt(db, target, attempt.attemptId, saved => saved.fallback === "cancel_run" && saved.cancel?.requestId === requestId,
    saved => ({ ...saved, fallback: "cancel_requested" }), async (tx, paid) => {
      await logActivity(tx as unknown as Db, { companyId: paid.companyId, actorType: "user", actorId: userId ?? "board",
        action: "heartbeat.cancelled", entityType: "heartbeat_run", entityId: paid.id, details: { agentId: paid.agentId } });
    }, paid => paid.status === "cancelled" && object(object(paid.resultJson).nativeCancellation).intentId === cancellationIntentId(requestId)));
}

/** `pause`: a manual Pause was sent to the same turn. Sent by this owner, its interrupt is joined on the session. Sent by an
 * earlier one (`elsewhere`), nothing is sent again, but how the turn ended is looked up all the same. True: look again. */
async function deliverPersonStopInterrupt(db: Db, target: Owned, attempt: Attempt, pause?: { elsewhere: boolean; acknowledged: boolean }) {
  const { companyId, runId } = target;
  // The turn closed with the words of a stopped one: the Pause's interrupt landed, and the two presses share it.
  if (pause && await readTurnEnding(db, { companyId, runId, turnId: attempt.turnId }) === "stopped") {
    await settlePersonStopAttempt(db, target, attempt, "acknowledged");
    return;
  }
  if (await db.transaction(tx => settleOvertakenPersonStop(tx, companyId, runId, attempt))) return;
  // A turn.interrupted for this turn is the provider's own record that the
  // interrupt landed, for example before a predecessor could settle it.
  const [interrupted] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.interrupted"),
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${attempt.turnId}`)).limit(1);
  if (interrupted) { await settlePersonStopAttempt(db, target, attempt, "acknowledged"); return; }
  if (pause?.elsewhere) {
    const { attachedNativeTurn } = await import("./native-session-executor.js");
    const live = await attachedNativeTurn(runId).catch(() => attempt.turnId);
    if (live === undefined) return; // No session yet: its attachment wakes this queue again.
    if (live !== attempt.turnId) return true; // The turn is over. Its end is stored next, and says how.
    await settlePersonStopAttempt(db, target, attempt, pause.acknowledged ? "acknowledged" : "unconfirmed");
    return;
  }
  const { interruptAttachedPersonTurn } = await import("./native-session-executor.js");
  const claimFailures: unknown[] = [];
  // Recorded as sent by this generation before the provider call.
  const claim = () => changeOwnedAttempt(db, target, attempt.attemptId, saved => saved.state === "pending", saved => ({ ...saved,
    dispatchedAt: now(), ownerBootId: target.owner.bootId, ownerGeneration: target.owner.generation })).then(Boolean)
    .catch(error => { claimFailures.push(error); return false; });
  const result = await interruptAttachedPersonTurn(runId, attempt.turnId, claim).catch(() => null);
  if (claimFailures.length) throw claimFailures[0];
  if (result === undefined) return;
  // No live turn means this call sent nothing. A predecessor that sent this
  // attempt may still have stopped the turn, so that case stays unconfirmed.
  await settlePersonStopAttempt(db, target, attempt,
    result === "no_turn" ? attempt.dispatchedAt ? "unconfirmed" : "no_turn" : result ? "acknowledged" : "unconfirmed");
}

/** The owner binds a held Stop (pressed before any turn was published) to the run's first turn once it
 * is live; the accepting API may be gone. A hold the first turn passed by missed it. */
async function bindHeldPersonStop(db: Db, companyId: string, runId: string) {
  return db.transaction(async tx => {
    const [run] = await tx.select().from(heartbeatRuns).where(and(scope(companyId, runId), eq(heartbeatRuns.status, "running"))).for("no key update");
    const records = readRecords(run?.resultJson, runId), presses = records.presses;
    if (!run || !presses.some(press => press.target === "hold" && !press.attemptId)) return null;
    const [first] = await tx.select({ turnId: sql<string>`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'` }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started")))
      .orderBy(asc(heartbeatRunEvents.seq)).limit(1);
    if (!first) return "waiting" as const;
    const live = await readActiveNativeTurn(tx, companyId, runId);
    let attempts = records.attempts, attempt: Attempt | undefined;
    if (live === first.turnId) {
      attempt = attempts.find(saved => saved.turnId === live && saved.state === "pending");
      if (!attempt) attempts = [...attempts, attempt = { companyId, turnId: live, attemptId: randomUUID(), state: "pending" }];
    } else {
      // The provider's own record that the first turn was interrupted, for example by an earlier
      // server's hold: the held Stop landed.
      const [interrupted] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
        eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.interrupted"),
        sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${first.turnId}`)).limit(1);
      if (interrupted) attempt = attempts.find(saved => saved.turnId === first.turnId && saved.state === "acknowledged");
      if (interrupted && !attempt) attempts = [...attempts, attempt = { companyId, turnId: first.turnId, attemptId: randomUUID(),
        state: "acknowledged", settledAt: now() }];
    }
    const bindTo = attempt?.attemptId ?? null;
    const bound = presses.map(press => press.target === "hold" && !press.attemptId
      ? bindTo ? { ...press, attemptId: bindTo } : { ...press, target: "no_op" as const } : press);
    await writeRecords(tx, companyId, runId, run.resultJson, { mark: records.mark, attempts, presses: bound });
    return attempt ?? null;
  });
}

/** Owner side: pending attempts, held Stops and owed run cancellations for this controller's live
 * executions, including runs that finished before their attempt was read. Returns whether any of them
 * needs another scan. */
export async function deliverOwnedPersonStops(db: Db, runIds: string[], bootId: string, signal: AbortSignal,
  cancellation?: PersonStopRunCancellation) {
  const result = heartbeatRuns.resultJson;
  // Every form readRecords reads: the two arrays; #468's arrays inside the mark; before them one attempt
  // at personStop.interrupt and a hold as personStopHeld beside the mark.
  const has = (path: string, match: unknown) => sql`${result} #> ${sql.raw(`'{${path}}'`)} @> ${JSON.stringify(match)}::jsonb`;
  const attemptsWith = (match: Record<string, string>) =>
    or(has("personStopAttempts", [match]), has("personStop,attempts", [match]), has("personStop,interrupt", match));
  const hold = { target: "hold", attemptId: null };
  const held = sql<boolean>`${heartbeatRuns.status} = 'running' and (${has("personStopPresses", [hold])} or ${has("personStop,presses", [hold])}
    or (${result} -> 'personStopPresses' is null and ${result} #> '{personStop,presses}' is null and ${result} -> 'personStopHeld' is not null
      and ${result} #> '{personStop,requestedAt}' is not null and ${result} #> '{personStop,interrupt}' is null))`;
  const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    issueId: nativeRunFinalizations.issueId, generation: nativeRunFinalizations.controllerGeneration, held })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId))).where(and(
      inArray(heartbeatRuns.id, runIds), eq(nativeRunFinalizations.controllerBootId, bootId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
      or(attemptsWith({ state: "pending" }), held, cancellation ? attemptsWith({ fallback: "cancel_run" }) : undefined),
    ));
  let again = false;
  for (const row of rows) {
    signal.throwIfAborted();
    if (!activeNativeExecutionRunIds.has(row.id)) continue;
    const target = { companyId: row.companyId, runId: row.id, issueId: row.issueId, agentId: row.agentId,
      owner: { bootId, generation: row.generation } };
    if (row.held && await bindHeldPersonStop(db, row.companyId, row.id) === "waiting") again = true;
    const read = async () => (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(scope(row.companyId, row.id)))[0]?.result;
    const current = await read();
    const pause = object(current?.pauseTurnRequest), sender = object(pause.dispatchedBy);
    for (const attempt of readRecords(current, row.id).attempts) if (attempt.state === "pending") {
      const sent = pause.turnId === attempt.turnId && Boolean(pause.dispatchedAt);
      if (await deliverPersonStopInterrupt(db, target, attempt, sent ? { acknowledged: pause.state === "acknowledged",
        elsewhere: sender.bootId !== bootId || sender.generation !== row.generation } : undefined)) again = true;
    }
    if (cancellation) for (const attempt of readRecords(await read(), row.id).attempts) {
      if (attempt.fallback === "cancel_run" && !await payOwedCancellation(db, cancellation, target, attempt)) again = true;
    }
  }
  return again;
}
