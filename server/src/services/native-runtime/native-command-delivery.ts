import { heartbeatRunEvents, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic } from "../cross-process-work.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, type DeliveryQueue } from "../delivery-work-notifications.js";

const activeTurnEvents = ["turn.started", "turn.accepted"];

async function readLastTurnEvent(db: Pick<Db, "select">, companyId: string, runId: string) {
  const [event] = await db.select({ type: heartbeatRunEvents.eventType,
    turnId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId'`,
  }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    inArray(heartbeatRunEvents.eventType, [...activeTurnEvents, "turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"]),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' is not null`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return event;
}

export async function readActiveNativeTurn(db: Pick<Db, "select">, companyId: string, runId: string) {
  const event = await readLastTurnEvent(db, companyId, runId);
  return event && activeTurnEvents.includes(event.type) ? event.turnId : null;
}

/** Fork: the event with which this turn ended, as the Runner reported it. Undefined while that isn't saved, and once the run has begun another turn. */
export async function readNativeTurnEnd(db: Pick<Db, "select">, companyId: string, runId: string, turnId: string) {
  const event = await readLastTurnEvent(db, companyId, runId);
  return event?.turnId === turnId && !activeTurnEvents.includes(event.type) ? event.type : undefined;
}

export type NativeCommandOwner = { bootId: string; generation: number };
export type NativeCommandOwnerTarget = { companyId: string; runId: string; owner: NativeCommandOwner };

const ownerRow = ({ companyId, runId, owner }: NativeCommandOwnerTarget) => and(
  eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, companyId),
  eq(nativeRunFinalizations.controllerBootId, owner.bootId), eq(nativeRunFinalizations.controllerGeneration, owner.generation));

export function nativeCommandOwnerLiveCondition(target: NativeCommandOwnerTarget) {
  return sql`exists (select 1 from ${nativeRunFinalizations} where ${ownerRow(target)}
    and ${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp())`;
}

/** The owner check for every write an owner makes on a run's commands, in two steps.
 * First, before the issue and run locks, lock the run's coordinator row for this boot
 * and generation. There is no time in this statement: a clock read in a locking
 * statement can precede its own lock wait. False: this generation lost the run. */
export async function lockNativeCommandOwner(tx: Pick<Db, "select">, target: NativeCommandOwnerTarget) {
  const [locked] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .where(ownerRow(target)).for("share");
  return Boolean(locked);
}

/** Second, after the transaction's last lock wait and directly before it writes: the
 * lease of the locked row by the database clock, in a statement that cannot wait.
 * False: write nothing and leave the command for the run's current owner. */
export async function nativeCommandOwnerLive(tx: Pick<Db, "select">, target: NativeCommandOwnerTarget) {
  const [row] = await tx.select({ live: sql<boolean>`${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()` })
    .from(nativeRunFinalizations).where(ownerRow(target));
  return row?.live === true;
}

export function durableNativeResponsesEnabled(): boolean {
  return process.env.PAPERCLIP_EPHEMERAL_SERVER === "true" || crossProcessWorkEnabled();
}

export function registerNativeCommandTopics(db: Db): () => void {
  if (!crossProcessWorkEnabled()) return () => {};
  const unsubscribe = [
    registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.nativeCancellation, { roles: ["api", "controller"] }),
    registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.nativeSteering, { roles: ["api", "controller"] }),
    registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.nativeRuntimeResponses, { roles: ["controller"] }),
  ];
  return () => { for (const stop of unsubscribe) stop(); };
}

let attachmentListeners: Set<() => void> | undefined;

/** Fork: also on a server of its own, which takes over the runs of the server before it. */
export function subscribeNativeCommandOwnerAttachment(wake: () => void) {
  const listeners = attachmentListeners ??= new Set();
  listeners.add(wake);
  return () => { listeners.delete(wake); };
}

export function notifyNativeCommandOwnerAttached() {
  if (attachmentListeners) for (const wake of attachmentListeners) wake();
}

export function notifyNativeCommand(tx: object, topic: DeliveryQueue, runId?: string): Promise<void> {
  return notifyDeliveryWork(tx, topic, crossProcessWorkEnabled() ? runId : undefined);
}

export function waitForNativeCommandAck<T>(db: Db, topic: DeliveryQueue, runId: string, timeoutMs: number,
  pendingError: () => Error, read: () => Promise<T | undefined>, finalCheckLeadMs?: number): Promise<T> {
  return new Promise((resolve, reject) => {
    let settled = false, reading = false, dirty = false;
    const finish = (error?: unknown, result?: T) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(finalCheck);
      unsubscribe();
      if (error) reject(error); else resolve(result!);
    };
    const check = async () => {
      dirty = true;
      if (reading || settled) return;
      reading = true;
      try {
        do {
          dirty = false;
          const result = await read();
          if (result !== undefined) finish(undefined, result);
        } while (dirty && !settled);
      } catch (error) { finish(error); }
      finally { reading = false; }
    };
    const unsubscribe = subscribeDatabaseWork(db, topic, (event, hints) => {
      if (event === "settled" && (!hints || hints.has(runId))) void check();
    });
    // An optional last read shortly before the deadline, for state that does not notify this queue.
    // The deadline never waits on that read: a stalled database still answers on time.
    const finalCheck = finalCheckLeadMs === undefined ? undefined
      : setTimeout(() => void check(), timeoutMs - Math.min(finalCheckLeadMs, timeoutMs / 2));
    const timer = setTimeout(() => finish(pendingError()), timeoutMs);
    void check();
  });
}
