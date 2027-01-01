import { AsyncLocalStorage } from "node:async_hooks";
import type { Response } from "express";
import { STORAGE_OUTAGE_WAIT, StorageWaitTimeout } from "../storage/storage-unavailable.js";

// Admission belongs to the caller, not to a read scope (history, plugin sync
// and maintenance also open those). Only launch work opts in to the longer FIFO.
type Caller = { run: boolean; signal: AbortSignal };
const caller = new AsyncLocalStorage<Caller>();
export const runSkillIo = () => caller.getStore()?.run === true;
export const skillIoSignal = () => caller.getStore()?.signal;
export const detachedSkillIo = <T>(work: () => T) => caller.exit(work);

export function withSkillPageIo(res: Response, next: () => void) {
  // Most GETs don't touch package storage. Subscribe only on the first read.
  let stop: AbortController | undefined;
  caller.run({
    run: false,
    get signal() {
      if (!stop) {
        const controller = stop = new AbortController();
        if (res.destroyed || res.writableEnded) controller.abort();
        else res.once("close", () => controller.abort());
      }
      return stop.signal;
    },
  }, next);
}

export async function withRunSkillIo<T>(stop: AbortSignal | undefined, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
  stop?.throwIfAborted();
  const lifetime = new AbortController();
  const signal = stop ? AbortSignal.any([stop, lifetime.signal]) : lifetime.signal;
  // One budget for every wave, including admission, transfer and fallbacks.
  const timer = setTimeout(() => lifetime.abort(new StorageWaitTimeout()), STORAGE_OUTAGE_WAIT.budgetMs);
  timer.unref();
  try {
    const result = await caller.run({ run: true, signal }, work, signal);
    signal.throwIfAborted();
    return result;
  } catch (error) {
    // Streams and SDKs may have translated the deadline to a generic AbortError.
    signal.throwIfAborted();
    throw error;
  } finally {
    clearTimeout(timer);
    lifetime.abort(); // also retire queued siblings of a failed Promise.all
  }
}
