import { isUuidLike } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { logger } from "../middleware/logger.js";
import { registerCrossProcessWorkTopic, sendCrossProcessWorkBatch } from "./cross-process-work.js";

// Fork: which running runs somebody watches. A run's log may wait longer for the object store only while nobody does.
//
// The process that holds a page's socket knows the runs the page shows (`live.interests`); the process that owns the run writes
// its log. The first tells the second at once, and again every RENEW_MS. A watch the owner has not heard of for LEASE_MS ends.
// The signal carries ids only and grants nothing: a false one can only make a log write as often as it did before this file.
export const RUN_LOG_WATCH_TOPIC = "run-log-watch";
const LEASE_MS = 30_000;
const RENEW_MS = 10_000;
const RETRY_MS = 1_000;
/** A connection that has not named its runs by then is an older client, which receives every run of its company. */
const NEGOTIATION_MS = 5_000;
const EVERY_RUN = "*";
/** Sent with every renewal, also when nobody watches anything, so that silence means a lost signal and not an empty house. */
const BEAT = "beat";

const key = (companyId: string, runId: string) => `${companyId}:${runId}`;
/** Watched by a connection or a reader of this process: how many. */
const interests = new Map<string, number>();
/** Watched by another process, or read a moment ago: until when. */
const leases = new Map<string, number>();
/** The logs this process writes. */
const writers = new Map<string, Set<() => void>>();
let everythingUntil = 0;
let announce: ((keys: readonly string[]) => void) | undefined;
/** Until when this process may believe that nobody watches a run it has not heard about. */
let hearingUntil = 0;

function covered(item: string, now: number) {
  return interests.has(item) || (leases.get(item) ?? 0) > now;
}
function watched(companyId: string, runId: string, now = Date.now()) {
  return everythingUntil > now || covered(key(companyId, runId), now) || covered(key(companyId, EVERY_RUN), now);
}
const companyOf = (item: string) => item.slice(0, item.indexOf(":"));

/** Apply a change, then wake each writer whose run became watched by it: it writes what is waiting at once. */
function becomingWatched(changed: readonly string[] | null, change: () => void) {
  const now = Date.now(), items = changed && new Set(changed);
  const affected = [...writers.keys()].filter(writer => {
    const [companyId, runId] = [companyOf(writer), writer.slice(writer.indexOf(":") + 1)];
    return (items === null || items.has(writer) || items.has(key(companyId, EVERY_RUN))) && !watched(companyId, runId, now);
  });
  change();
  for (const writer of affected) for (const wake of writers.get(writer) ?? []) wake();
}

function addInterest(items: readonly string[]) {
  const fresh = items.filter(item => !interests.has(item));
  becomingWatched(fresh, () => { for (const item of items) interests.set(item, (interests.get(item) ?? 0) + 1); });
  if (fresh.length) announce?.(fresh);
}
function removeInterest(items: readonly string[]) {
  for (const item of items) {
    const left = (interests.get(item) ?? 1) - 1;
    if (left > 0) interests.set(item, left);
    else interests.delete(item);
  }
}

/** One live connection. Until it names its runs it may be an older client that receives them all. */
export function watchRunLogsOfConnection(companyId: string) {
  let held: string[] = [];
  let stopped = false;
  const hold = (next: string[]) => {
    if (stopped) return;
    const previous = held;
    held = next;
    addInterest(next);
    removeInterest(previous);
  };
  let negotiation: NodeJS.Timeout | undefined = setTimeout(() => hold([key(companyId, EVERY_RUN)]), NEGOTIATION_MS);
  negotiation.unref?.();
  return {
    set(runIds: ReadonlySet<string>) {
      clearTimeout(negotiation);
      negotiation = undefined;
      hold([...runIds].filter(isUuidLike).map(runId => key(companyId, runId.toLowerCase())));
    },
    stop() {
      if (stopped) return;
      clearTimeout(negotiation);
      stopped = true;
      removeInterest(held);
      held = [];
    },
  };
}

/** A consumer inside the server that relays one run's output as it comes. */
export function watchRunLog(companyId: string, runId: string): () => void {
  const items = [key(companyId, runId)];
  let held = true;
  addInterest(items);
  return () => { if (held) { held = false; removeInterest(items); } };
}

/** Somebody read the log of a run that is still going, without a live connection. A poll keeps the watch. */
export function noteRunLogRead(companyId: string, runId: string): void {
  const item = key(companyId, runId), now = Date.now();
  // Half a lease left is enough: a reader that polls does not send a signal for each read.
  if (interests.has(item) || (leases.get(item) ?? 0) - now > LEASE_MS / 2) return;
  becomingWatched([item], () => leases.set(item, now + LEASE_MS));
  announce?.([item]);
}

export interface RunLogBackground {
  /** Nobody watches the run now, and this process would hear of it if somebody did. */
  mayWait(): boolean;
  /** Called when somebody starts to watch. Returns the unsubscribe. */
  onWatched(wake: () => void): () => void;
}

/**
 * What the writer of one run's log asks. For the first `watchedForMs` the run counts as watched: a person who has just written
 * waits for its first words, and a process that has just taken a run over has not heard yet who watches it.
 */
export function runLogBackground(companyId: string, runId: string, watchedForMs = 0): RunLogBackground {
  const from = Date.now() + watchedForMs;
  const item = key(companyId, runId);
  return {
    mayWait() {
      const now = Date.now();
      return hearingUntil > now && now >= from && !watched(companyId, runId, now);
    },
    onWatched(wake) {
      let wakes = writers.get(item);
      if (!wakes) writers.set(item, wakes = new Set());
      wakes.add(wake);
      return () => {
        wakes.delete(wake);
        if (!wakes.size && writers.get(item) === wakes) writers.delete(item);
      };
    },
  };
}

/** How long a run counts as watched after its process took it over from another: one renewal, and time for it to arrive. */
export const RUN_LOG_TAKEOVER_WATCH_MS = RENEW_MS + 5_000;

/**
 * Connect the watchers of this process with the writers. Without a database, one process holds both. A writer that cannot hear of a
 * watcher writes as if there were one: until this is called, after `stop`, and once nothing at all has arrived for LEASE_MS.
 */
export function registerRunLogWatch(crossProcessDb: Db | null): { stop(): void } {
  const stops: Array<() => void> = [];
  if (crossProcessDb) {
    const pending = new Set<string>();
    let sending = false;
    let retry: NodeJS.Timeout | undefined;
    const send = async () => {
      if (sending) return;
      sending = true;
      try {
        while (pending.size) {
          const batch = [...pending];
          pending.clear();
          try { await sendCrossProcessWorkBatch(crossProcessDb, RUN_LOG_WATCH_TOPIC, batch); }
          catch (error) {
            for (const item of batch) if (item === BEAT || covered(item, Date.now())) pending.add(item);
            logger.warn({ err: error, runs: batch.length }, "could not announce the watched run logs");
            retry ??= setTimeout(() => { retry = undefined; void send(); }, RETRY_MS);
            retry.unref?.();
            return;
          }
        }
      } finally { sending = false; }
    };
    stops.push(registerCrossProcessWorkTopic(crossProcessDb, RUN_LOG_WATCH_TOPIC, { roles: ["controller"], payload: "batch", selfDelivery: true }));
    stops.push(subscribeDatabaseWork(crossProcessDb, RUN_LOG_WATCH_TOPIC, (event, items) => {
      if (event !== "settled") return;
      const until = Date.now() + LEASE_MS;
      hearingUntil = until;
      // Without items the list was too long, or notifications were missed: anybody may be watching anything.
      if (!items?.size) { becomingWatched(null, () => { everythingUntil = until; }); return; }
      const valid = [...items].filter(item => {
        const [companyId, runId, ...rest] = item.split(":");
        return !rest.length && isUuidLike(companyId) && (runId === EVERY_RUN || isUuidLike(runId));
      });
      becomingWatched(valid, () => { for (const item of valid) leases.set(item, until); });
    }));
    announce = items => { for (const item of items) pending.add(item); void send(); };
    stops.push(() => { announce = undefined; clearTimeout(retry); });
    announce([BEAT, ...interests.keys()]);
  } else hearingUntil = Number.POSITIVE_INFINITY;
  const renewal = setInterval(() => {
    const now = Date.now();
    for (const [item, until] of leases) if (until <= now) leases.delete(item);
    announce?.([BEAT, ...interests.keys()]);
  }, RENEW_MS);
  renewal.unref?.();
  return {
    stop() {
      clearInterval(renewal);
      for (const stop of stops.splice(0)) stop();
      hearingUntil = 0;
    },
  };
}
