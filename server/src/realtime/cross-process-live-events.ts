import { randomUUID } from "node:crypto";
import type { Db } from "@paperclipai/db";
import { isUuidLike, LIVE_EVENT_TYPES, type LiveEvent } from "@paperclipai/shared";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { registerCrossProcessWorkTopic, publishCrossProcessWorkBatch } from "../services/cross-process-work.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { subscribeCompanyLivePublications } from "../services/live-events.js";
import { logger } from "../middleware/logger.js";
import {
  liveEventEntry, materializeLiveEvent, MAX_RUN_SOURCE_FLAGS, needsLiveEventSourceRow, readLiveEventSourceRows,
  supersededRunStatus, type LiveEventEntry, type LiveEventSourceRows,
} from "./live-event-source-rows.js";
import {
  encodeLiveEvent, isPositiveInteger, liveEventGap, packLiveEventBatch,
  readLiveEventPacket, unpackLiveEventEntries, type EncodedLiveEvent,
} from "./live-event-batch.js";

export const CROSS_PROCESS_LIVE_EVENT_TOPIC = "live-events";
const LIVE_EVENT_PUBLISHERS_TOPIC = "live-event-publishers";
const TICK_MS = 100;
const PUBLISHER_HEARTBEAT_MS = 5_000;
const PUBLISHER_TIMEOUT_MS = 3 * PUBLISHER_HEARTBEAT_MS;
const SHUTDOWN_FLUSH_MS = 5_000;
const MAX_QUEUE_BYTES = 1024 * 1024;
const MAX_QUEUED_EVENTS = 4000;
const MAX_PUBLISHERS = 1024;
const eventTypes = new Set<string>(LIVE_EVENT_TYPES);
// Event ids are unique only per publisher. A delivered event carries its publisher under a symbol: object spread
// (a per-socket projection) keeps it, and JSON never sends it.
const LIVE_EVENT_PUBLISHER = Symbol("live event publisher");
type PublishedLiveEvent = LiveEvent & { [LIVE_EVENT_PUBLISHER]?: string };

/** The identity of a delivered cross-process event, or null for an event that did not come through delivery. */
export function crossProcessLiveEventKey(event: LiveEvent): string | null {
  const publisher = (event as PublishedLiveEvent)[LIVE_EVENT_PUBLISHER];
  return publisher === undefined ? null : `${publisher}:${event.id}`;
}

type Client = { event: (value: LiveEvent) => void; resync: () => void };
type Assembly = {
  publisher: string;
  sequence: number;
  count: number;
  items: unknown[][];
  bytes: number;
};

function failure(error: unknown) {
  for (let cause = error, depth = 0; depth < 4 && cause !== null && typeof cause === "object"; depth++) {
    const { code } = cause as { code?: unknown };
    if (typeof code === "string" && /^[A-Z0-9_]{1,40}$/.test(code)) return { code };
    cause = (cause as { cause?: unknown }).cause;
  }
  const name = error instanceof Error ? error.name : "";
  return { code: ["Error", "AbortError", "TimeoutError", "SyntaxError", "TypeError", "RangeError"].includes(name) ? name : "unknown" };
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseEntry(entry: unknown): LiveEventEntry {
  if (!Array.isArray(entry)) throw new Error("Invalid live event entry");
  if (entry[0] === "g" && entry.length === 1) return ["g"];
  if (entry[0] === "f") {
    const value: unknown = entry[1];
    if (record(value) && typeof value.companyId === "string" && isUuidLike(value.companyId)
      && isPositiveInteger(value.id) && typeof value.type === "string" && eventTypes.has(value.type)
      && typeof value.createdAt === "string" && record(value.payload)) return entry as LiveEventEntry;
  } else if (typeof entry[1] === "string" && isUuidLike(entry[1]) && isPositiveInteger(entry[3]) && typeof entry[4] === "string") {
    if (entry[0] === "a" && typeof entry[2] === "string" && isUuidLike(entry[2])
      && (entry[5] === null || typeof entry[5] === "string")) return entry as LiveEventEntry;
    if (entry[0] === "r" && isPositiveInteger(entry[2]) && isPositiveInteger(entry[5]) && entry[5] <= MAX_RUN_SOURCE_FLAGS && record(entry[6])) return entry as LiveEventEntry;
  }
  throw new Error("Invalid live event entry");
}

export function registerCrossProcessLiveEvents(db: Db) {
  const unregisterTopic = registerCrossProcessWorkTopic(db, CROSS_PROCESS_LIVE_EVENT_TOPIC, {
    roles: ["api", "controller"], payload: "batch", selfDelivery: true,
  });
  const unregisterPublishers = registerCrossProcessWorkTopic(db, LIVE_EVENT_PUBLISHERS_TOPIC, {
    roles: ["api", "controller"], payload: "batch",
  });
  const stopWatching = subscribeDatabaseWork(db, LIVE_EVENT_PUBLISHERS_TOPIC, (event, items) => {
    if (event !== "settled" || !items) return;
    for (const item of items) {
      if (isUuidLike(item)) {
        observePeer(item);
      } else if (item.startsWith("-") && isUuidLike(item.slice(1))) {
        peers.delete(item.slice(1));
      }
    }
  });
  const stopReceiving = subscribeDatabaseWork(db, CROSS_PROCESS_LIVE_EVENT_TOPIC, (event, items) => {
    if (event !== "settled") return;
    if (!items?.size) reconnect();
    else for (const packet of items) {
      try { receive(packet); }
      catch (error) {
        logger.warn(failure(error), "could not read cross-process live event packet");
        reconnect();
      }
    }
  });
  const publisher = randomUUID();
  const clients = new Map<string, Set<Client>>();
  const seen = new Map<string, number>();
  const peers = new Map<string, number>();
  const queue: EncodedLiveEvent[] = [];
  let queuedBytes = 0;
  let sequence = 0;
  let nextFlushAt: number | null = null;
  let retry: string[] | undefined;
  let stopped = false;
  let stopping: Promise<void> | undefined;
  let announcing: Promise<void> | undefined;
  const lanes = new Map<string, Promise<void>>();
  const waitingReads: (() => void)[] = [];
  const noSourceRows: LiveEventSourceRows = new Map();
  let reads = 0;
  let generation = 0;
  let pendingBytes = 0;
  let assembly: Assembly | undefined;

  function resync(companyId?: string) {
    for (const listeners of companyId ? [clients.get(companyId)] : clients.values()) {
      for (const listener of listeners ?? []) listener.resync();
    }
  }

  function reconnect() {
    generation++;
    assembly = undefined;
    seen.clear();
    resync();
  }

  function observePeer(peer: string) {
    if (peer === publisher) return;
    peers.delete(peer);
    if (peers.size >= MAX_PUBLISHERS) peers.delete(peers.keys().next().value!);
    peers.set(peer, Date.now() + PUBLISHER_TIMEOUT_MS);
  }

  const expiry = setInterval(() => {
    const now = Date.now();
    let lostPublisher = false;
    for (const [peer, deadline] of peers) {
      if (deadline > now) continue;
      peers.delete(peer);
      lostPublisher = true;
    }
    if (lostPublisher) resync();
  }, PUBLISHER_HEARTBEAT_MS);
  expiry.unref?.();

  function publishPresence(item: string) {
    return db.transaction(tx => publishCrossProcessWorkBatch(tx, LIVE_EVENT_PUBLISHERS_TOPIC, [item]));
  }

  function announce() {
    announcing ??= publishPresence(publisher)
      .catch(error => { logger.warn(failure(error), "could not announce cross-process live event publisher"); })
      .finally(() => { announcing = undefined; });
    return announcing;
  }
  const presence = setInterval(announce, PUBLISHER_HEARTBEAT_MS);
  presence.unref?.();
  const announced = announce();

  async function flush() {
    if (!retry && queue.length) {
      const batch = packLiveEventBatch(publisher, ++sequence, queue);
      queue.splice(0, batch.length);
      queuedBytes -= batch.bytes;
      retry = batch.packets;
    }
    if (!retry) return;
    const packets = retry;
    await db.transaction(tx => publishCrossProcessWorkBatch(tx, CROSS_PROCESS_LIVE_EVENT_TOPIC, packets));
    retry = undefined;
  }

  const coordinator = createDeliveryWorkCoordinator({
    owner: db,
    canRun: () => true,
    onError: error => logger.warn(failure(error), "could not publish cross-process live events"),
  });
  const sender = coordinator.register(DELIVERY_QUEUES.liveEventPublication, {
    retryMs: TICK_MS,
    coalesceMs: TICK_MS,
    async run() {
      if (nextFlushAt === null || Date.now() < nextFlushAt) return;
      try { await flush(); }
      finally { nextFlushAt = retry || queue.length ? Date.now() + TICK_MS : null; }
    },
    hasPending: async () => false,
    nextRunAt: () => nextFlushAt,
  });

  function append(event: EncodedLiveEvent) {
    if (queue.length >= MAX_QUEUED_EVENTS || queuedBytes + event.bytes > MAX_QUEUE_BYTES) {
      queue.length = 0;
      queue.push(liveEventGap);
      queuedBytes = liveEventGap.bytes;
    }
    if (event !== liveEventGap || queue.at(-1) !== liveEventGap) {
      queuedBytes += event.bytes;
      queue.push(event);
    }
    if (nextFlushAt === null) nextFlushAt = Date.now() + TICK_MS;
    sender.wake();
  }

  const unsubscribe = subscribeCompanyLivePublications((event, source) => {
    if (stopped || !isUuidLike(event.companyId)) return;
    try {
      // A whole event that fits one notification item travels inline, so receivers read
      // nothing back. Only a larger one travels as a reference to its stored row.
      const whole = encodeLiveEvent(["f", event]);
      const entry = whole?.parts.length === 1 ? undefined : liveEventEntry(event, source);
      append((entry && entry[0] !== "f" ? encodeLiveEvent(entry) : whole) ?? liveEventGap);
    } catch (error) {
      logger.warn(failure(error), "could not serialize live event publication");
      append(liveEventGap);
    }
  });

  async function readSourceRows(entries: LiveEventEntry[], epoch: number): Promise<LiveEventSourceRows> {
    if (reads < 2) reads++;
    else await new Promise<void>(resolve => waitingReads.push(resolve));
    try {
      return epoch === generation && !stopped ? await readLiveEventSourceRows(db, entries) : noSourceRows;
    } finally {
      const next = waitingReads.shift();
      if (next) next();
      else reads--;
    }
  }

  function deliver(companyId: string, entries: LiveEventEntry[], rows: Promise<LiveEventSourceRows> | undefined, epoch: number,
    source: string) {
    const previous = lanes.get(companyId) ?? Promise.resolve();
    const delivered = previous.then(async () => {
      if (epoch !== generation || stopped) return;
      let sourceRows = noSourceRows;
      if (rows) {
        try { sourceRows = await rows; }
        catch {
          if (epoch === generation) resync(companyId);
          return;
        }
        if (epoch !== generation || stopped) return;
      }
      for (const entry of entries) {
        if (entry[0] === "g") { resync(companyId); continue; }
        const event = entry[0] === "f" ? entry[1] : materializeLiveEvent(entry, sourceRows);
        if (!event) { resync(companyId); continue; }
        if (supersededRunStatus(event, sourceRows)) continue;
        (event as PublishedLiveEvent)[LIVE_EVENT_PUBLISHER] = source;
        for (const listener of clients.get(companyId) ?? []) listener.event(event);
      }
    }).catch(error => {
      logger.warn(failure(error), "could not deliver cross-process live events");
      if (epoch === generation) resync(companyId);
    });
    lanes.set(companyId, delivered);
    void delivered.then(() => { if (lanes.get(companyId) === delivered) lanes.delete(companyId); });
    return delivered;
  }

  function receive(payload: string) {
    if (stopped || !clients.size) return;
    const { publisher, sequence, index, count, entries } = readLiveEventPacket(payload);
    const previous = seen.get(publisher);
    if (previous !== undefined && sequence <= previous) return;
    if (assembly && (assembly.publisher !== publisher || assembly.sequence !== sequence)) reconnect();
    if (!assembly && index === 0) assembly = { publisher, sequence, count, items: [], bytes: 0 };
    if (!assembly || assembly.count !== count || assembly.items.length !== index) { reconnect(); return; }
    assembly.items.push(entries);
    assembly.bytes += Buffer.byteLength(payload);
    if (index + 1 !== count) return;
    const { items, bytes } = assembly;
    assembly = undefined;
    observePeer(publisher);
    if (pendingBytes + bytes > MAX_QUEUE_BYTES) { reconnect(); return; }
    if (seen.size >= MAX_PUBLISHERS && !seen.has(publisher)) seen.delete(seen.keys().next().value!);
    seen.delete(publisher);
    seen.set(publisher, sequence);
    const epoch = generation;
    const companies = new Map<string, LiveEventEntry[]>();
    const add = (companyId: string, entry: LiveEventEntry) => {
      const list = companies.get(companyId);
      if (list) list.push(entry);
      else companies.set(companyId, [entry]);
    };
    if (previous !== undefined && sequence !== previous + 1) for (const companyId of clients.keys()) add(companyId, ["g"]);
    const sourceEntries: LiveEventEntry[] = [];
    for (const value of unpackLiveEventEntries(items)) {
      const entry = parseEntry(value);
      if (entry[0] === "g") {
        for (const companyId of clients.keys()) add(companyId, entry);
        continue;
      }
      const companyId = entry[0] === "f" ? entry[1].companyId : entry[1];
      if (!clients.has(companyId)) continue;
      add(companyId, entry);
      if (needsLiveEventSourceRow(entry)) sourceEntries.push(entry);
    }
    if (!companies.size) return;
    const rows = sourceEntries.length ? readSourceRows(sourceEntries, epoch) : undefined;
    void rows?.catch(error => logger.warn(failure(error), "could not read cross-process live event sources"));
    pendingBytes += bytes;
    void Promise.all(Array.from(companies, ([companyId, list]) => deliver(companyId, list, rows, epoch, publisher)))
      .finally(() => { pendingBytes -= bytes; });
  }

  async function stop() {
    stopped = true;
    generation++;
    unsubscribe();
    stopReceiving();
    stopWatching();
    clearInterval(expiry);
    clearInterval(presence);
    const deadline = AbortSignal.timeout(SHUTDOWN_FLUSH_MS);
    const expired = new Promise<never>((_, reject) => {
      deadline.addEventListener("abort", () => reject(deadline.reason), { once: true });
    });
    try {
      await Promise.race([coordinator.stop(), expired]);
      while (retry || queue.length) await Promise.race([flush(), expired]);
      await Promise.race([announcing, expired]);
      await Promise.race([publishPresence(`-${publisher}`), expired]);
    } catch (error) {
      logger.warn(failure(error), "could not finish cross-process live event publication");
    } finally {
      unregisterTopic();
      unregisterPublishers();
    }
  }

  return {
    ready: Promise.all([sender.ready, announced]).then(() => undefined),
    stop: () => stopping ??= stop(),
    subscribe(companyId: string, event: Client["event"], resync: Client["resync"]) {
      let listeners = clients.get(companyId);
      if (!listeners) clients.set(companyId, listeners = new Set());
      const client = { event, resync };
      listeners.add(client);
      return () => {
        listeners.delete(client);
        if (!listeners.size) clients.delete(companyId);
        if (!clients.size) reconnect();
      };
    },
  };
}
