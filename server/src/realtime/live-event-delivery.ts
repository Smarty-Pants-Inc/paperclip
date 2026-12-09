import type { LiveEvent } from "@paperclipai/shared";
import { AsyncLocalStorage } from "node:async_hooks";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { beginIdleTrackedWork } from "../services/task-admission.js";
import { logger } from "../middleware/logger.js";

export const LIVE_DELIVERY_MAX_ITEMS = 1_000;
export const LIVE_DELIVERY_MAX_BYTES = 1024 * 1024;
const CONGESTION_DEADLINE_MS = 5_000;
const SHARED_READS_MAX_AGE_MS = 250;
const SHARED_READS_MAX_EVENTS = 100;
export type LiveDeliveryReads = Map<string, Promise<unknown>>;
// MEASUREMENT ONLY: the parts of the frame being authorized or decorated, so an
// overflow, resync or close can say which reads its frame was waiting on.
type FramePart = { kind: string; how: "read" | "reused"; startMs: number; endMs: number | null; failed?: true };
type FrameTrace = { type: string; dequeuedAt: number; enqueuedBeforeMs: number; authorizeEndMs: number | null;
  decorateStartMs: number | null; decorateEndMs: number | null; parts: FramePart[] };
const frameTraces = new AsyncLocalStorage<FrameTrace>();
const FRAME_PARTS_MAX = 24;
function readKind(key: string) {
  const own = key.startsWith("[") ? key.slice(key.lastIndexOf("]:") + 2) : key;
  return own.split(":")[0] || "unknown";
}
function traceRead(key: string, how: FramePart["how"], promise: Promise<unknown>) {
  const trace = frameTraces.getStore();
  if (!trace || trace.parts.length >= FRAME_PARTS_MAX) return;
  const part: FramePart = { kind: readKind(key), how, startMs: Date.now() - trace.dequeuedAt, endMs: null };
  trace.parts.push(part);
  promise.then(() => { part.endMs = Date.now() - trace.dequeuedAt; },
    () => { part.endMs = Date.now() - trace.dequeuedAt; part.failed = true; });
}
function frameView(trace: FrameTrace | undefined) {
  if (!trace) return null;
  return { type: trace.type, enqueuedBeforeMs: trace.enqueuedBeforeMs, elapsedMs: Date.now() - trace.dequeuedAt,
    authorizeEndMs: trace.authorizeEndMs, decorateStartMs: trace.decorateStartMs, decorateEndMs: trace.decorateEndMs,
    parts: trace.parts.map(part => ({ ...part })) };
}

export function sharedDeliveryRead<T>(reads: LiveDeliveryReads | undefined, key: string, read: () => Promise<T>): Promise<T> {
  if (!reads) {
    const direct = read();
    traceRead(key, "read", direct);
    return direct;
  }
  const existing = reads.get(key);
  if (existing) {
    traceRead(key, "reused", existing);
    return existing as Promise<T>;
  }
  const pending = read();
  traceRead(key, "read", pending);
  reads.set(key, pending);
  pending.catch(() => { if (reads.get(key) === pending) reads.delete(key); });
  return pending;
}
// MEASUREMENT ONLY (scratch build, not for merge): every 5 s, one log line with
// each socket's pending work in that window, and one line per overflow, resync
// and close with the socket's queue at that moment.
type DeliveryWindow = { enqueued: number; sent: number; skipped: number; maxItems: number; maxBytes: number;
  maxBuffered: number; waitMaxMs: number; waitSumMs: number; waitN: number; authMaxMs: number; authSumMs: number;
  authN: number; decorateMaxMs: number; overflow: Record<string, number>; resync: Record<string, number>;
  closes: Record<string, number>; slowest: (ReturnType<typeof frameView> & { totalMs: number }) | null };
const freshWindow = (): DeliveryWindow => ({ enqueued: 0, sent: 0, skipped: 0, maxItems: 0, maxBytes: 0, maxBuffered: 0,
  waitMaxMs: 0, waitSumMs: 0, waitN: 0, authMaxMs: 0, authSumMs: 0, authN: 0, decorateMaxMs: 0, overflow: {}, resync: {},
  closes: {}, slowest: null });
const sampledDeliveries = new Set<() => Record<string, unknown> | null>();
// Event lines wait for the sampler, so delivery code never calls the logger itself.
const pendingDeliveryEvents: Array<Record<string, unknown>> = [];
let nextDeliveryId = 0;
let deliverySampler: ReturnType<typeof setInterval> | undefined;
// The process's own timers, taken at load: a test's fake timers neither run nor count the sampler.
const samplerSetInterval = globalThis.setInterval.bind(globalThis);
const deliveryLoopDelay = monitorEventLoopDelay({ resolution: 20 });
function startDeliverySampler() {
  if (deliverySampler) return;
  deliveryLoopDelay.enable();
  deliverySampler = samplerSetInterval(() => {
    const events = pendingDeliveryEvents.splice(0);
    if (!sampledDeliveries.size && !events.length) return;
    for (const event of events) logger.warn({ liveDeliveryEvent: event }, "live delivery event");
    const active = [...sampledDeliveries].map(sample => sample()).filter(Boolean);
    logger.info({ liveDeliverySample: { at: new Date().toISOString(), sockets: sampledDeliveries.size,
      loopDelayMs: { p99: Math.round(deliveryLoopDelay.percentile(99) / 1e5) / 10, max: Math.round(deliveryLoopDelay.max / 1e5) / 10 },
      active } }, "live delivery sample");
    deliveryLoopDelay.reset();
  }, 5_000);
  deliverySampler.unref?.();
}
// Per-run streams: sent only to clients that asked for the run. Tool progress
// follows its run's transcript, since only an open transcript shows it.
const transcript = (event: LiveEvent) => event.type === "heartbeat.run.event" || event.type === "heartbeat.run.log"
  || event.type === "heartbeat.run.tool_progress";
const runId = (event: LiveEvent) => typeof event.payload.runId === "string" ? event.payload.runId : null;
interface Socket {
  readyState: number;
  bufferedAmount?: number;
  send(data: string, callback?: (error?: Error) => void): void;
  close(code?: number, reason?: string): void;
}

export function createLiveEventDelivery(input: {
  socket: Socket;
  authorize(event: LiveEvent, reads: LiveDeliveryReads): Promise<LiveEvent | null>;
  decorate(event: LiveEvent): Promise<LiveEvent>;
  onError(error: unknown): void;
  label?: string;
}) {
  const { socket } = input;
  let negotiated = false;
  let revision = 0;
  let interests = new Set<string>();
  let queued: Array<{ event: LiveEvent; bytes: number; epoch: number; seq: number; at: number }> = [];
  let enqueuedSeq = 0;
  let reads: LiveDeliveryReads = new Map();
  let readsCoverSeq = 0;
  let readsOpenedAt = 0;
  let readsServed = 0;
  function readsFor(seq: number) {
    const now = Date.now();
    if (seq > readsCoverSeq || readsServed >= SHARED_READS_MAX_EVENTS || now - readsOpenedAt >= SHARED_READS_MAX_AGE_MS) {
      reads = new Map(); readsCoverSeq = enqueuedSeq; readsOpenedAt = now; readsServed = 0;
    }
    readsServed += 1;
    return reads;
  }
  function closeReads() { reads = new Map(); readsCoverSeq = 0; }
  let retainedBytes = 0;
  let retainedItems = 0;
  let epoch = 0;
  let draining = false;
  let disposed = false;
  let needsResync = false;
  let resyncReason = "delivery_overflow";
  let notifiedRevision = -1;
  let congestionTimer: ReturnType<typeof setTimeout> | undefined;
  let pendingReadTimer: ReturnType<typeof setTimeout> | undefined;
  const activityAt = new Map<string, number>();
  const deliveryId = ++nextDeliveryId;
  const openedAt = Date.now();
  let measured = freshWindow();
  let workStartedAt = 0;
  let currentFrame: FrameTrace | undefined;
  let lastFrame: FrameTrace | undefined;
  const count = (bucket: Record<string, number>, key: string) => { bucket[key] = (bucket[key] ?? 0) + 1; };
  const queueState = () => {
    const now = Date.now();
    return { id: deliveryId, label: input.label ?? null, items: retainedItems, bytes: retainedBytes, buffered: socket.bufferedAmount ?? 0,
      oldestAgeMs: queued.length ? now - queued[0]!.at : 0, inflightMs: workStartedAt ? now - workStartedAt : 0,
      draining, needsResync, negotiated };
  };
  const note = (kind: string, reason: string) => {
    if (pendingDeliveryEvents.length < 10_000) pendingDeliveryEvents.push({ at: new Date().toISOString(), kind, reason, ...queueState(),
      frame: frameView(currentFrame), lastFrame: currentFrame ? null : frameView(lastFrame) });
  };
  const sample = () => {
    const window = measured;
    measured = freshWindow();
    const idle = !window.enqueued && !window.sent && !retainedItems && !Object.keys(window.overflow).length
      && !Object.keys(window.closes).length;
    if (idle) return null;
    return { ...queueState(), ageS: Math.round((Date.now() - openedAt) / 1000), enqueued: window.enqueued,
      sent: window.sent, skipped: window.skipped, maxItems: window.maxItems, maxBytes: window.maxBytes,
      maxBuffered: window.maxBuffered, waitMaxMs: window.waitMaxMs,
      waitAvgMs: window.waitN ? Math.round(window.waitSumMs / window.waitN) : 0, authMaxMs: window.authMaxMs,
      authAvgMs: window.authN ? Math.round(window.authSumMs / window.authN) : 0, authN: window.authN,
      decorateMaxMs: window.decorateMaxMs, overflow: window.overflow, resync: window.resync, closes: window.closes,
      slowestFrameOver1s: window.slowest };
  };
  sampledDeliveries.add(sample);
  startDeliverySampler();
  const isOpen = () => !disposed && socket.readyState === 1;
  const room = (bytes: number, items = 1) => retainedItems + items <= LIVE_DELIVERY_MAX_ITEMS
    && retainedBytes + bytes + (socket.bufferedAmount ?? 0) <= LIVE_DELIVERY_MAX_BYTES;
  const wants = (event: LiveEvent) => !negotiated || !transcript(event) || interests.has(runId(event) ?? "");
  function dispose() {
    sampledDeliveries.delete(sample);
    disposed = true; epoch += 1;
    for (const item of queued) { retainedBytes -= item.bytes; retainedItems -= 1; }
    queued = []; activityAt.clear(); closeReads();
    if (congestionTimer) clearTimeout(congestionTimer);
    if (pendingReadTimer) clearTimeout(pendingReadTimer);
    congestionTimer = pendingReadTimer = undefined;
  }
  function closeBacklog(reason: string) {
    count(measured.closes, `1013:${reason}`);
    note("close_1013", reason);
    dispose();
    socket.close(1013, "persistent event backlog");
  }
  function control(value: object): boolean {
    const encoded = JSON.stringify(value);
    if (!isOpen() || !room(Buffer.byteLength(encoded))) return false;
    socket.send(encoded, error => { if (error) { note("close_1011", "control_send_failed"); socket.close(1011, "live delivery failed"); } });
    return true;
  }
  function resync() {
    if (!needsResync || !isOpen() || notifiedRevision === revision) return;
    if (control({ type: "live.resync", version: 1, revision, reason: resyncReason })) {
      notifiedRevision = revision;
      count(measured.resync, resyncReason);
      note("resync_sent", resyncReason);
    }
  }
  function overflow(reason = "delivery_overflow", cause = reason) {
    count(measured.overflow, cause);
    note("overflow", cause);
    if (!negotiated) { count(measured.closes, `1013:not_negotiated:${cause}`); socket.close(1013, "event backlog"); return; }
    epoch += 1;
    for (const item of queued) { retainedBytes -= item.bytes; retainedItems -= 1; }
    queued = [];
    needsResync = true;
    resyncReason = reason;
    if (!congestionTimer) {
      congestionTimer = setTimeout(() => {
        congestionTimer = undefined;
        if (needsResync || draining || (socket.bufferedAmount ?? 0) >= LIVE_DELIVERY_MAX_BYTES / 2) {
          closeBacklog(needsResync ? "resync_not_answered_5s" : draining ? "still_draining_5s" : "socket_buffer_half_full_5s");
        }
      }, CONGESTION_DEADLINE_MS);
      congestionTimer.unref?.();
    }
    resync();
  }
  function project(event: LiveEvent): LiveEvent | null {
    if (wants(event)) return event;
    const id = runId(event);
    if (!id) return null;
    const now = Date.now();
    if (now - (activityAt.get(id) ?? -Infinity) < 1_000) return null;
    if (activityAt.size >= LIVE_DELIVERY_MAX_ITEMS) activityAt.delete(activityAt.keys().next().value!);
    activityAt.set(id, now);
    return { ...event, type: "heartbeat.run.activity", payload: { runId: id, agentId: event.payload.agentId,
      lastOutputAt: event.createdAt } };
  }
  async function drain() {
    if (draining) return;
    draining = true;
    const finishIdleWork = beginIdleTrackedWork();
    try {
      while (queued.length && isOpen()) {
        const item = queued.shift()!;
        let frame: FrameTrace | undefined;
        try {
          if (item.epoch !== epoch || !wants(item.event)) { measured.skipped += 1; continue; }
          const startedAt = workStartedAt = Date.now();
          const waited = startedAt - item.at;
          measured.waitMaxMs = Math.max(measured.waitMaxMs, waited); measured.waitSumMs += waited; measured.waitN += 1;
          pendingReadTimer = setTimeout(() => closeBacklog("one_event_read_or_decorate_over_5s"), CONGESTION_DEADLINE_MS);
          pendingReadTimer.unref?.();
          frame = currentFrame = { type: item.event.type, dequeuedAt: startedAt, enqueuedBeforeMs: waited, authorizeEndMs: null,
            decorateStartMs: null, decorateEndMs: null, parts: [] };
          const traced = frame;
          const visible = await frameTraces.run(traced, () => input.authorize(item.event, readsFor(item.seq)));
          const authorizedAt = Date.now();
          traced.authorizeEndMs = authorizedAt - startedAt;
          measured.authMaxMs = Math.max(measured.authMaxMs, authorizedAt - startedAt);
          measured.authSumMs += authorizedAt - startedAt; measured.authN += 1;
          if (!visible || item.epoch !== epoch || !wants(item.event) || !isOpen()) { measured.skipped += 1; continue; }
          if (!(transcript(visible) || visible.type === "heartbeat.run.activity")) traced.decorateStartMs = Date.now() - startedAt;
          const decorated = transcript(visible) || visible.type === "heartbeat.run.activity"
            ? visible : await frameTraces.run(traced, () => input.decorate(visible));
          if (traced.decorateStartMs !== null) traced.decorateEndMs = Date.now() - startedAt;
          measured.decorateMaxMs = Math.max(measured.decorateMaxMs, Date.now() - authorizedAt);
          if (item.epoch !== epoch || !wants(item.event) || !isOpen()) { measured.skipped += 1; continue; }
          const encoded = JSON.stringify(decorated);
          const bytes = Buffer.byteLength(encoded);
          if (bytes > LIVE_DELIVERY_MAX_BYTES || retainedBytes - item.bytes + bytes + (socket.bufferedAmount ?? 0) > LIVE_DELIVERY_MAX_BYTES) {
            overflow("delivery_overflow", bytes > LIVE_DELIVERY_MAX_BYTES ? "event_over_1mb" : "send_bytes_over_limit"); continue;
          }
          measured.sent += 1;
          socket.send(encoded, error => {
            if (error) { note("close_1011", "event_send_failed"); socket.close(1011, "live delivery failed"); }
            else resync();
          });
        } catch (error) {
          if (!isOpen()) continue;
          input.onError(error);
          if (negotiated) overflow("delivery_overflow", "read_failed");
        } finally {
          if (frame) {
            const totalMs = Date.now() - frame.dequeuedAt;
            if (totalMs >= 1_000 && totalMs > (measured.slowest?.totalMs ?? 0)) measured.slowest = { ...frameView(frame)!, totalMs };
            lastFrame = frame;
          }
          currentFrame = undefined;
          workStartedAt = 0;
          if (pendingReadTimer) clearTimeout(pendingReadTimer);
          pendingReadTimer = undefined;
          retainedBytes -= item.bytes; retainedItems -= 1;
        }
      }
    } finally {
      closeReads();
      try { draining = false; resync(); }
      finally { finishIdleWork(); }
    }
  }
  return {
    receive(raw: string) {
      if (!isOpen()) return;
      if (Buffer.byteLength(raw) > 64 * 1024) { socket.close(1009, "interest message too large"); return; }
      let value: unknown;
      try { value = JSON.parse(raw); } catch { return; }
      if (!value || typeof value !== "object") return;
      if ((value as { type?: unknown }).type === "live.hello") {
        if ((value as { version?: unknown }).version === 1) control({ type: "live.capabilities", version: 1, capabilities: ["run-interests"] });
        return;
      }
      if ((value as { type?: unknown }).type !== "live.interests") return;
      const message = value as { version?: unknown; revision?: unknown; runIds?: unknown };
      if (message.version !== 1 || !Number.isSafeInteger(message.revision) || Number(message.revision) <= revision
        || !Array.isArray(message.runIds) || message.runIds.length > LIVE_DELIVERY_MAX_ITEMS
        || message.runIds.some(id => typeof id !== "string" || id.length > 128 || !/^[a-zA-Z0-9_-]+$/.test(id))) {
        socket.close(1008, "invalid run interests"); return;
      }
      negotiated = true;
      const unnotifiedGap = needsResync && notifiedRevision !== revision;
      revision = Number(message.revision);
      interests = new Set(message.runIds);
      needsResync = unnotifiedGap;
      if (control({ type: "live.subscribed", version: 1, revision })) {
        resync();
        if (!needsResync && !draining && (socket.bufferedAmount ?? 0) < LIVE_DELIVERY_MAX_BYTES / 2 && congestionTimer) {
          clearTimeout(congestionTimer); congestionTimer = undefined;
        }
      } else overflow("delivery_overflow", "subscribed_frame_no_room");
    },
    enqueue(source: LiveEvent) {
      if (!isOpen()) return;
      if (source.type === "heartbeat.run.status") activityAt.delete(runId(source) ?? "");
      if (needsResync) return;
      const event = project(source);
      if (!event) return;
      const bytes = Buffer.byteLength(JSON.stringify(event));
      if (!room(bytes)) {
        overflow("delivery_overflow", retainedItems + 1 > LIVE_DELIVERY_MAX_ITEMS ? "queue_over_1000_items"
          : retainedBytes + bytes > LIVE_DELIVERY_MAX_BYTES ? "queue_over_1mb" : "socket_buffer_full");
        return;
      }
      queued.push({ event, bytes, epoch, seq: ++enqueuedSeq, at: Date.now() }); retainedBytes += bytes; retainedItems += 1;
      measured.enqueued += 1;
      measured.maxItems = Math.max(measured.maxItems, retainedItems);
      measured.maxBytes = Math.max(measured.maxBytes, retainedBytes);
      measured.maxBuffered = Math.max(measured.maxBuffered, socket.bufferedAmount ?? 0);
      void drain();
    },
    requestResync: () => overflow("controller_change"),
    dispose,
    metrics: () => ({ retainedBytes, retainedItems, negotiated, revision, needsResync }),
  };
}
