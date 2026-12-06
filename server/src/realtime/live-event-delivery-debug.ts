// TEST-only snapshot of the delivery state machine. Kept out of the disabled hot path.
// The parity harness compares wire bytes, closes, metrics and read calls with the original.
import type { LiveEvent } from "@paperclipai/shared";
import { beginIdleTrackedWork } from "../services/task-admission.js";
import { LIVE_DELIVERY_MAX_ITEMS, LIVE_DELIVERY_MAX_BYTES, type LiveDeliveryReads } from "./live-event-delivery.js";
import { createDeliveryDebug } from "./live-delivery-debug.js";
const CONGESTION_DEADLINE_MS = 5_000;
const SHARED_READS_MAX_AGE_MS = 250;
const SHARED_READS_MAX_EVENTS = 100;
const transcript = (event: LiveEvent) => event.type === "heartbeat.run.event" || event.type === "heartbeat.run.log" || event.type === "heartbeat.run.tool_progress";
const runId = (event: LiveEvent) => typeof event.payload.runId === "string" ? event.payload.runId : null;
interface Socket { readyState: number; bufferedAmount?: number; send(data: string, callback?: (error?: Error) => void): void; close(code?: number, reason?: string): void; }
import { readRevisions } from "./live-event-delivery.js";
export function createDebugLiveEventDelivery(input: {
  socket: Socket;
  debugCompanyId?: string;
  authorize(event: LiveEvent, reads: LiveDeliveryReads): Promise<LiveEvent | null>;
  decorate(event: LiveEvent): Promise<LiveEvent>;
  admit?(event: LiveEvent): boolean;
  onError(error: unknown): void;
}) {
  const debug = createDeliveryDebug(input.debugCompanyId ?? "unknown");
  const socket = { get readyState() { return input.socket.readyState; },
    get bufferedAmount() { return input.socket.bufferedAmount; },
    send: input.socket.send.bind(input.socket),
    close(code?: number, reason?: string) { debug.emit("close-requested", { closeCode: code, closeReason: reason }); input.socket.close(code, reason); },
  };
  let negotiated = false;
  let revision = 0;
  let interests = new Set<string>();
  let queued: Array<{ event: LiveEvent; bytes: number; epoch: number; seq: number; at: number }> = [];
  let enqueuedSeq = 0;
  let accessRevision = 0;
  function createReads(): LiveDeliveryReads {
    const reads: LiveDeliveryReads = new Map();
    readRevisions.set(reads, () => accessRevision);
    return reads;
  }
  let reads = createReads();
  let readsCoverSeq = 0;
  let readsOpenedAt = 0;
  let readsServed = 0;
  function readsFor(seq: number) {
    const now = Date.now();
    if (seq > readsCoverSeq || readsServed >= SHARED_READS_MAX_EVENTS || now - readsOpenedAt >= SHARED_READS_MAX_AGE_MS) {
      reads = createReads(); readsCoverSeq = enqueuedSeq; readsOpenedAt = now; readsServed = 0;
    }
    readsServed += 1;
    return reads;
  }
  function closeReads() { reads = createReads(); readsCoverSeq = 0; }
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
  let activeAt: number | undefined;
  let activeType: LiveEvent["type"] | undefined;
  let lastControlFailure: string | undefined;
  const activityAt = new Map<string, number>();
  const isOpen = () => !disposed && socket.readyState === 1;
  const room = (bytes: number, items = 1) => retainedItems + items <= LIVE_DELIVERY_MAX_ITEMS
    && retainedBytes + bytes + (socket.bufferedAmount ?? 0) <= LIVE_DELIVERY_MAX_BYTES;
  const wants = (event: LiveEvent) => !negotiated || !transcript(event) || interests.has(runId(event) ?? "");
  debug.snapshot = () => ({ negotiated, interestsCount: interests.size, revision,
    queuedItems: queued.length, retainedItems, retainedBytes,
    queuedBytes: queued.reduce((sum, item) => sum + item.bytes, 0),
    oldestQueuedAgeMs: queued.length ? Date.now() - queued[0]!.at : 0,
    bufferedAmount: socket.bufferedAmount ?? 0, draining, needsResync, inFlightType: activeType ?? null,
    oldestAgeMs: Math.max(0, Date.now() - Math.min(activeAt ?? Date.now(), queued[0]?.at ?? Date.now())),
    queueTypes: Object.fromEntries(queued.reduce((m, {event}) => m.set(event.type, (m.get(event.type) ?? 0) + 1), new Map<string, number>())),
  });
  function overflowCause(bytes: number, items = 1) {
    if (retainedItems + items > LIVE_DELIVERY_MAX_ITEMS) return "items";
    if (retainedBytes + bytes > LIVE_DELIVERY_MAX_BYTES) return "bytes";
    return "bufferedAmount";
  }
  function dispose() {
    debug.emit("dispose"); debug.stop();
    disposed = true; epoch += 1;
    for (const item of queued) { retainedBytes -= item.bytes; retainedItems -= 1; }
    queued = []; activityAt.clear(); closeReads();
    if (congestionTimer) clearTimeout(congestionTimer);
    if (pendingReadTimer) clearTimeout(pendingReadTimer);
    congestionTimer = pendingReadTimer = undefined;
  }
  function closeBacklog() {
    dispose();
    socket.close(1013, "persistent event backlog");
  }
  function control(value: object): boolean {
    const encoded = JSON.stringify(value);
    if (!isOpen() || !room(Buffer.byteLength(encoded))) {
      lastControlFailure = overflowCause(Buffer.byteLength(encoded)); return false;
    }
    lastControlFailure = undefined;
    debug.count("sent", (value as { type?: string }).type ?? "control");
    socket.send(encoded, error => { if (error) socket.close(1011, "live delivery failed"); });
    return true;
  }
  function resync() {
    if (!needsResync || !isOpen() || notifiedRevision === revision) return;
    if (control({ type: "live.resync", version: 1, revision, reason: resyncReason })) {
      notifiedRevision = revision; debug.resync();
    }
  }
  function overflow(reason = "delivery_overflow", overflowReason = "read_error") {
    if (!needsResync && !congestionTimer) debug.newEpisode();
    debug.overflow(overflowReason, reason);
    if (!negotiated) { socket.close(1013, "event backlog"); return; }
    for (const item of queued) debug.count("droppedOverflow", item.event.type);
    epoch += 1;
    for (const item of queued) { retainedBytes -= item.bytes; retainedItems -= 1; }
    queued = [];
    needsResync = true;
    resyncReason = reason;
    if (!congestionTimer) {
      congestionTimer = setTimeout(() => {
        congestionTimer = undefined;
        if (needsResync || draining || (socket.bufferedAmount ?? 0) >= LIVE_DELIVERY_MAX_BYTES / 2) closeBacklog();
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
        activeAt = item.at; activeType = item.event.type;
        const frame = debug.frame(item.event.type);
        try {
          if (item.epoch !== epoch || !wants(item.event)) continue;
          pendingReadTimer = setTimeout(closeBacklog, CONGESTION_DEADLINE_MS);
          pendingReadTimer.unref?.();
          // An access hint received while any awaited read/decorator is in flight
          // fences its result. Reauthorize the SAME item, preserving the line
          // and its original 5 s deadline; never send an obsolete allow.
          while (item.epoch === epoch && wants(item.event) && isOpen()) {
            const revision = accessRevision;
            const visible = await frame.read("authorize", () => input.authorize(item.event, readsFor(item.seq)));
            if (revision !== accessRevision) continue;
            if (!visible || item.epoch !== epoch || !wants(item.event) || !isOpen()) break;
            const decorated = transcript(visible) || visible.type === "heartbeat.run.activity"
              ? visible : await frame.read("decorate.taskToastEligible", () => input.decorate(visible));
            if (revision !== accessRevision) continue;
            if (item.epoch !== epoch || !wants(item.event) || !isOpen()) break;
            const encoded = JSON.stringify(decorated);
            const bytes = Buffer.byteLength(encoded);
            if (bytes > LIVE_DELIVERY_MAX_BYTES || retainedBytes - item.bytes + bytes + (socket.bufferedAmount ?? 0) > LIVE_DELIVERY_MAX_BYTES) {
              overflow("delivery_overflow", bytes > LIVE_DELIVERY_MAX_BYTES || retainedBytes - item.bytes + bytes > LIVE_DELIVERY_MAX_BYTES ? "bytes" : "bufferedAmount"); break;
            }
            debug.count("sent", decorated.type);
            socket.send(encoded, error => {
              if (error) socket.close(1011, "live delivery failed");
              else resync();
            });
            break;
          }
        } catch (error) {
          if (!isOpen()) continue;
          input.onError(error);
          if (negotiated) overflow();
        } finally {
          if (pendingReadTimer) clearTimeout(pendingReadTimer);
          pendingReadTimer = undefined;
          retainedBytes -= item.bytes; retainedItems -= 1;
          frame.finish(); activeAt = undefined; activeType = undefined;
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
      } else overflow("delivery_overflow", lastControlFailure ?? "control_unavailable");
    },
    enqueue(source: LiveEvent) {
      if (!isOpen()) return;
      debug.count("entering", source.type);
      if (source.type === "heartbeat.run.status") activityAt.delete(runId(source) ?? "");
      if (needsResync) { debug.count("droppedResync", source.type); return; }
      const event = project(source);
      if (!event) { debug.count("droppedProject", source.type); return; }
      debug.count("projected", event.type);
      if (event.type !== source.type) debug.count("transformedProject", source.type);
      if (input.admit?.(event) === false) { debug.count("droppedAdmit", event.type); return; }
      const bytes = Buffer.byteLength(JSON.stringify(event));
      if (!room(bytes)) { debug.count("rejectedOverflow", event.type); overflow("delivery_overflow", overflowCause(bytes)); return; }
      queued.push({ event, bytes, epoch, seq: ++enqueuedSeq, at: Date.now() }); debug.count("enqueued", event.type); retainedBytes += bytes; retainedItems += 1;
      void drain();
    },
    createReads,
    invalidateAccess() { accessRevision += 1; closeReads(); },
    debugClose: (code?: number) => debug.emit("close", { closeCode: code }),
    requestResync: () => overflow("controller_change", "controller_change"),
    dispose,
    metrics: () => ({ retainedBytes, retainedItems, negotiated, revision, needsResync }),
  };
}
