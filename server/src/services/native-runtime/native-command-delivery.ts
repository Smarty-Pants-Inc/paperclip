import { heartbeatRunEvents, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic } from "../cross-process-work.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, type DeliveryQueue } from "../delivery-work-notifications.js";

export async function readActiveNativeTurn(db: Pick<Db, "select">, companyId: string, runId: string) {
  const activeEvents = ["turn.started", "turn.accepted"];
  const [event] = await db.select({ type: heartbeatRunEvents.eventType,
    turnId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId'`,
  }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    inArray(heartbeatRunEvents.eventType, [...activeEvents, "turn.completed", "turn.failed", "turn.cancelled", "turn.interrupted"]),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' is not null`,
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return event && activeEvents.includes(event.type) ? event.turnId : null;
}

export type NativeCommandOwner = { bootId: string; generation: number };

/** A command outcome is recorded only while the controller generation that acted
 * still holds an unexpired lease on the run. The share lock keeps that true until
 * the settling transaction commits; take it before the run row. */
export async function holdsNativeCommandLease(tx: Pick<Db, "select">, companyId: string, runId: string, owner: NativeCommandOwner) {
  const [held] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.controllerBootId, owner.bootId), eq(nativeRunFinalizations.controllerGeneration, owner.generation),
    gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`))).for("share");
  return Boolean(held);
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

export function subscribeNativeCommandOwnerAttachment(wake: () => void) {
  if (!crossProcessWorkEnabled()) return undefined;
  const listeners = attachmentListeners ??= new Set();
  listeners.add(wake);
  return () => { listeners.delete(wake); };
}

export function notifyNativeCommandOwnerAttached() {
  if (attachmentListeners && crossProcessWorkEnabled()) for (const wake of attachmentListeners) wake();
}

export function notifyNativeCommand(tx: object, topic: DeliveryQueue, runId?: string): Promise<void> {
  return notifyDeliveryWork(tx, topic, crossProcessWorkEnabled() ? runId : undefined);
}

export function waitForNativeCommandAck<T>(db: Db, topic: DeliveryQueue, runId: string, timeoutMs: number,
  pendingError: () => Error, read: () => Promise<T | undefined>): Promise<T> {
  return new Promise((resolve, reject) => {
    let settled = false, reading = false, dirty = false;
    const finish = (error?: unknown, result?: T) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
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
    const timer = setTimeout(() => finish(pendingError()), timeoutMs);
    void check();
  });
}
