import type { Db } from "@paperclipai/db";
import { tooManyRequests } from "../errors.js";
import {
  currentActivityOrigin,
  runOutsideActivityOrigin,
  type ActivityOrigin,
} from "./activity-origin.js";

export const MAX_COALESCED_BATCH_SIZE = 64;
export const MAX_PENDING_PER_COMPANY = 1024;

export interface PendingEntry<TItem, TResult> {
  item: TItem;
  resolve: (value: TResult) => void;
  reject: (reason: unknown) => void;
  /**
   * The origin of the request that queued this item, captured when it was queued. A batch writes many requests'
   * rows at once, so each row takes its own entry's origin, never the origin of the request that started the batch.
   */
  activityOrigin: ActivityOrigin | null;
}

export interface AdaptiveBatcherOptions {
  maxBatchSize?: number;
  maxPending?: number;
  backpressureMessage?: string;
}

interface CompanyBatchQueue<TItem, TResult> {
  inFlight: boolean;
  pending: Array<PendingEntry<TItem, TResult>>;
}

export function createAdaptiveCompanyBatcher<TItem, TResult>(
  runBatch: (
    db: Db,
    companyId: string,
    entries: Array<PendingEntry<TItem, TResult>>,
    allowFallback: boolean,
  ) => Promise<void>,
  options?: AdaptiveBatcherOptions,
) {
  const maxBatchSize = Math.max(1, options?.maxBatchSize ?? MAX_COALESCED_BATCH_SIZE);
  const maxPending = Math.max(maxBatchSize, options?.maxPending ?? MAX_PENDING_PER_COMPANY);
  const backpressureMessage =
    options?.backpressureMessage ??
    "Too many concurrent writes queued for this company; retry shortly";
  const queuesByDb = new WeakMap<
    object,
    Map<string, CompanyBatchQueue<TItem, TResult>>
  >();

  const drain = async (
    db: Db,
    companyId: string,
    companyQueues: Map<string, CompanyBatchQueue<TItem, TResult>>,
    queue: CompanyBatchQueue<TItem, TResult>,
  ): Promise<void> => {
    if (queue.inFlight) return;
    queue.inFlight = true;
    try {
      while (queue.pending.length > 0) {
        const batch = queue.pending.splice(0, maxBatchSize);
        await runBatch(db, companyId, batch, batch.length > 1);
      }
    } finally {
      queue.inFlight = false;
      if (queue.pending.length === 0) {
        companyQueues.delete(companyId);
      } else {
        void drain(db, companyId, companyQueues, queue);
      }
    }
  };

  return (db: Db, companyId: string, item: TItem): Promise<TResult> => {
    let companyQueues = queuesByDb.get(db);
    if (!companyQueues) {
      companyQueues = new Map();
      queuesByDb.set(db, companyQueues);
    }
    let queue = companyQueues.get(companyId);
    if (!queue) {
      queue = { inFlight: false, pending: [] };
      companyQueues.set(companyId, queue);
    }
    if (queue.pending.length >= maxPending) {
      return Promise.reject(
        tooManyRequests(backpressureMessage, {
          error: "rate_limited",
          code: "write_queue_full",
        }),
      );
    }
    return new Promise<TResult>((resolve, reject) => {
      queue.pending.push({ item, resolve, reject, activityOrigin: currentActivityOrigin() });
      if (!queue.inFlight) {
        // The drain serves every request queued while it runs, not only this one: it runs under no request's origin.
        runOutsideActivityOrigin(() => void drain(db, companyId, companyQueues, queue));
      }
    });
  };
}
