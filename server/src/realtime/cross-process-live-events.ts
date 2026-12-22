import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { outsideDatabaseRequestFence, type Db } from "@paperclipai/db";
import { isUuidLike, LIVE_EVENT_TYPES, type LiveEvent } from "@paperclipai/shared";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { registerCrossProcessWorkTopic, sendCrossProcessWorkBatch } from "../services/cross-process-work.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { STREAMING_ONLY_LIVE_EVENTS, subscribeCompanyLivePublications, type BackgroundLogFlow } from "../services/live-events.js";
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

type QueuedGap = EncodedLiveEvent & { kind: "gap"; companies?: string[] };
type QueuedEvent = QueuedGap | (EncodedLiveEvent & { kind: "stream" | "state"; companyId: string });

function gap(companies?: string[]): QueuedGap {
  // Repeated losses can outgrow a single batch. Never send a partial scope.
  const encoded = companies && encodeLiveEvent(["g", companies]);
  return encoded ? { ...encoded, kind: "gap", companies } : { ...liveEventGap, kind: "gap" };
}

type LogLane = { entries: EncodedLiveEvent[]; bytes: number; resume?: () => void };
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

function isStreamingOnly(event: LiveEvent) {
  if (event.type !== "heartbeat.run.event") return STREAMING_ONLY_LIVE_EVENTS.has(event.type);
  const { eventType, payload, issueId, runId } = event.payload;
  // Only plain output can be lost without recovery. Activations, run receipts and unknown types need it.
  if (eventType !== "assistant" && eventType !== "item.delta") return false;
  // Any native frame can reveal runtime selection, including a usage item or a text delta.
  if (record(payload) && "prpEvent" in payload) return false;
  // The first frame a tab sees for an issue run refreshes context usage. Only the tab knows which one.
  return typeof issueId !== "string" || typeof runId !== "string";
}

function parseEntry(entry: unknown): LiveEventEntry {
  if (!Array.isArray(entry)) throw new Error("Invalid live event entry");
  if (entry[0] === "g") {
    const ids = entry[1];
    return entry.length === 2 && Array.isArray(ids) && ids.length && ids.every(id => typeof id === "string" && isUuidLike(id))
      ? ["g", ids] : ["g"];
  }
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
  const queue: QueuedEvent[] = [];
  // Delayed logs are pulled straight into the wire batch, never dumped into the lossy
  // notification queue. One FIFO per (company, run); a different company gets the
  // next slot, not the slot after this company's entire backlog.
  const logs = new Map<string, Map<string, LogLane>>();
  let logBytes = 0;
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
    // Fork: one autocommit statement. The announcement writes nothing else, so a transaction only added BEGIN and COMMIT.
    return sendCrossProcessWorkBatch(db, LIVE_EVENT_PUBLISHERS_TOPIC, [item]);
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

  function* batchEntries(budget: number) {
    yield* queue;
    let bytes = 0;
    while (logs.size && bytes < budget) {
      const [company, runs] = logs.entries().next().value!;
      const [run, lane] = runs.entries().next().value!;
      const entry = lane.entries[0]!;
      yield entry;
      // The packer advances only after the whole event (including fragments) fits.
      bytes += entry.bytes;
      lane.entries.shift();
      lane.bytes -= entry.bytes;
      logBytes -= entry.bytes;
      if (lane.bytes < MAX_QUEUE_BYTES / 2) lane.resume?.();
      runs.delete(run);
      if (lane.entries.length) runs.set(run, lane);
      logs.delete(company);
      if (runs.size) logs.set(company, runs);
    }
  }

  async function flush(logBudget = 64 * 1024) {
    if (!retry && (queue.length || logs.size)) {
      const batch = packLiveEventBatch(publisher, ++sequence, logs.size ? batchEntries(logBudget) : queue);
      // Log entries are consumed by the iterator, not charged against the ordinary queue.
      for (const event of queue.splice(0, batch.length)) queuedBytes -= event.bytes;
      retry = batch.packets;
    }
    if (!retry) return;
    const packets = retry;
    // Fork: one autocommit statement for the whole batch, so its packets still commit together and in order.
    await sendCrossProcessWorkBatch(db, CROSS_PROCESS_LIVE_EVENT_TOPIC, packets);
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
      finally { nextFlushAt = retry || queue.length || logs.size ? Date.now() + TICK_MS : null; }
    },
    hasPending: async () => false,
    nextRunAt: () => nextFlushAt,
  });

  function warnGap(reason: string, companies: number | null, bytes: number | null, streaming: number, nonStreaming: number) {
    logger.warn({ reason, publisher, processId: process.pid, companies, droppedEvents: streaming + nonStreaming,
      bytes, streaming, nonStreaming }, "cross-process live event gap");
  }

  function dropBacklog() {
    const affected = new Set<string>();
    let unknown = false, streaming = 0, nonStreaming = 0, bytes = 0;
    for (const item of queue) {
      if (item.kind === "gap") {
        // The earlier gap has not reached a receiver yet. Carry it forward.
        if (!item.companies) unknown = true;
        else for (const id of item.companies) affected.add(id);
        continue;
      }
      bytes += item.bytes;
      if (item.kind === "stream") streaming++;
      else { nonStreaming++; affected.add(item.companyId); }
    }
    queue.length = 0;
    queuedBytes = 0;
    if (!unknown && !affected.size) return;
    const marker = gap(unknown ? undefined : [...affected]);
    queue.push(marker);
    queuedBytes = marker.bytes;
    if (nonStreaming) warnGap("publisher backlog", marker.companies?.length ?? null, bytes, streaming, nonStreaming);
  }

  function append(event: QueuedEvent, log?: { company: string; run: string; flow?: BackgroundLogFlow }) {
    if (log) {
      let runs = logs.get(log.company);
      if (!runs) logs.set(log.company, runs = new Map());
      let lane = runs.get(log.run);
      if (!lane) runs.set(log.run, lane = { entries: [], bytes: 0 });
      lane.entries.push(event);
      lane.bytes += event.bytes;
      logBytes += event.bytes;
      const { flow } = log;
      if (flow && lane.bytes >= MAX_QUEUE_BYTES && !lane.resume) {
        const full = lane;
        flow.ready = new Promise(resolve => {
          full.resume = () => { full.resume = undefined; flow.ready = undefined; resolve(); };
        });
      }
    } else {
      if (queue.length >= MAX_QUEUED_EVENTS || queuedBytes + event.bytes > MAX_QUEUE_BYTES) dropBacklog();
      queuedBytes += event.bytes;
      queue.push(event);
    }
    if (nextFlushAt === null) nextFlushAt = Date.now() + TICK_MS;
    // Fork: the flush's timer, and every retry it schedules, belongs to no call. Waking it inside a fenced run API call
    // made the flush run under that call's fence: 5 statements, a lock on its lease row, and no delivery once it was lost.
    outsideDatabaseRequestFence(() => sender.wake());
  }

  const unsubscribe = subscribeCompanyLivePublications((event, source) => {
    if (stopped || !isUuidLike(event.companyId)) return;
    const streaming = isStreamingOnly(event);
    let encoded: EncodedLiveEvent | undefined;
    let oversizedBytes: number | null = null;
    try {
      encoded = encodeLiveEvent(liveEventEntry(event, source), bytes => { oversizedBytes = bytes; });
    } catch {
      // Serialization can fail before the size is known. Never log the payload.
    }
    if (encoded) {
      const run = event.payload.runId, company = event.companyId;
      // Neither a later (now watched) piece nor the end of the run may overtake the tail.
      const flow = source && "backgroundLog" in source ? source.backgroundLog : undefined;
      const ordered = event.type === "heartbeat.run.log" || event.type === "heartbeat.run.status";
      const log = ordered && typeof run === "string" && (flow || logs.get(company)?.has(run));
      append({ ...encoded, kind: streaming ? "stream" : "state", companyId: company }, log ? { company, run, flow } : undefined);
    } else if (!streaming) {
      warnGap(oversizedBytes === null ? "serialization failure" : "oversized event", 1, oversizedBytes, 0, 1);
      append(gap([event.companyId]));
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
    if (pendingBytes + bytes > MAX_QUEUE_BYTES) {
      logger.warn({ reason: "receiver backlog", publisher, processId: process.pid, pendingBytes, bytes }, "cross-process live event gap");
      reconnect();
      return;
    }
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
    if (previous !== undefined && sequence !== previous + 1) {
      // A missing packet cannot name its companies, even when the next packet can.
      logger.warn({ reason: "sequence gap", publisher, processId: process.pid, previous, sequence }, "cross-process live event gap");
      for (const companyId of clients.keys()) add(companyId, ["g"]);
    }
    const sourceEntries: LiveEventEntry[] = [];
    for (const value of unpackLiveEventEntries(items)) {
      const entry = parseEntry(value);
      if (entry[0] === "g") {
        for (const companyId of entry[1] ?? clients.keys()) if (clients.has(companyId)) add(companyId, entry);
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
      // Target 32 ticks or fewer, subject to packet limits and the shutdown deadline.
      const finalRate = Math.max(16 * 1024, logBytes / 32);
      while (retry || queue.length || logs.size) {
        await Promise.race([flush(finalRate), expired]);
        // Several controllers can end together. Leave room for the receiving socket
        // to drain, still inside the existing shutdown deadline.
        if (logs.size) await delay(TICK_MS, undefined, { signal: deadline });
      }
      await Promise.race([announcing, expired]);
      await Promise.race([publishPresence(`-${publisher}`), expired]);
    } catch (error) {
      logger.warn(failure(error), "could not finish cross-process live event publication");
    } finally {
      for (const runs of logs.values()) for (const lane of runs.values()) lane.resume?.();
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
