import { EventEmitter } from "node:events";
import { afterTransactionCommit } from "@paperclipai/db";
import type { LiveEvent, LiveEventType } from "@paperclipai/shared";

type LiveEventPayload = Record<string, unknown>;
type LiveEventListener = (event: LiveEvent) => void;
/** Publisher pressure belongs to one recorder, never to other runs using the same database. */
export type BackgroundLogFlow = { ready?: Promise<void> };
export type LiveEventSource = { activityId: string } | { runEventId: number } | { backgroundLog: BackgroundLogFlow };

// Controller handoff skips these four streams. On cross-process overflow only logs, tool
// progress, activity and plain assistant or item.delta rows are stream-only. A prpEvent
// or an issue ID with a run ID makes even those rows state (see isStreamingOnly).
export const STREAMING_ONLY_LIVE_EVENTS: ReadonlySet<LiveEventType> = new Set<LiveEventType>([
  "heartbeat.run.event", // Transcript rows, native frames, plugin activations and run receipts.
  "heartbeat.run.log", // Output chunks.
  "heartbeat.run.tool_progress", // Latest progress snapshot for a running tool call.
  "heartbeat.run.activity", // Last output time for a run without a transcript subscription.
]);
type CompanyPublicationListener = (event: LiveEvent, source?: LiveEventSource) => void;

export type LiveEventResyncReason =
  | "delivery_overflow"
  | "controller_change"
  | "peer_sequence_gap"
  | "oversized_peer_event"
  | "unserializable_peer_event"
  | (string & {});

export interface CompanyLiveResyncSignal {
  companyId: string;
  reason: LiveEventResyncReason;
  originBootId?: string;
  createdAt: string;
}

export type CompanyLiveResyncListener = (signal: CompanyLiveResyncSignal) => void;

const emitter = new EventEmitter();
emitter.setMaxListeners(0);
const allCompanyEvents = Symbol("all-company-live-events");
let publicationEmitter: EventEmitter | undefined;
const localOutboundListeners = new Set<LiveEventListener>();
const companyResyncListeners = new Map<string, Set<CompanyLiveResyncListener>>();
const globalResyncListeners = new Set<CompanyLiveResyncListener>();

let nextEventId = 0;

function toLiveEvent(input: {
  companyId: string;
  type: LiveEventType;
  createdAt?: string;
  payload?: LiveEventPayload;
}): LiveEvent {
  nextEventId += 1;
  return {
    id: nextEventId,
    companyId: input.companyId,
    type: input.type,
    createdAt: input.createdAt && input.createdAt.length > 0 ? input.createdAt : new Date().toISOString(),
    payload: input.payload ?? {},
  };
}

function notifyLocalOutboundListeners(event: LiveEvent) {
  for (const listener of localOutboundListeners) {
    listener(event);
  }
}

export function publishLiveEvent(input: {
  companyId: string;
  type: LiveEventType;
  payload?: LiveEventPayload;
}, source?: LiveEventSource, options: { waitForCommit?: boolean } = {}) {
  const event = toLiveEvent(input);
  emitter.emit(input.companyId, event);
  emitter.emit(allCompanyEvents, event);
  if (publicationEmitter) {
    const publish = () => publicationEmitter?.emit("publication", event, source);
    // Other processes see an event once the rows it names are committed. An event that names no stored row
    // (waitForCommit false) goes now: an open transaction around the work would otherwise hold it back.
    if (options.waitForCommit === false) publish();
    else afterTransactionCommit(publish);
  }
  if (localOutboundListeners.size > 0) {
    notifyLocalOutboundListeners(event);
  }
  return event;
}

export function publishGlobalLiveEvent(input: {
  type: LiveEventType;
  payload?: LiveEventPayload;
}) {
  const event = toLiveEvent({ companyId: "*", type: input.type, payload: input.payload });
  emitter.emit("*", event);
  if (localOutboundListeners.size > 0) {
    notifyLocalOutboundListeners(event);
  }
  return event;
}

/**
 * Ingest a live event received from a remote peer instance. Fans out only to
 * local process subscribers (company/all-company or global `*`) and never
 * notifies local outbound peer listeners, preventing rebroadcast loops.
 */
export function ingestRemoteLiveEvent(input: {
  id?: number;
  companyId: string;
  type: LiveEventType;
  createdAt?: string;
  payload?: LiveEventPayload;
}): LiveEvent {
  const event = toLiveEvent({
    companyId: input.companyId,
    type: input.type,
    createdAt: input.createdAt,
    payload: input.payload,
  });
  if (event.companyId === "*") {
    emitter.emit("*", event);
  } else {
    emitter.emit(event.companyId, event);
    emitter.emit(allCompanyEvents, event);
  }
  return event;
}

/**
 * Fan out a company-scoped (or `*` wildcard) resync signal to local live-event
 * delivery subscribers without triggering outbound peer broadcasts.
 */
export function ingestCompanyResyncSignal(input: {
  companyId: string;
  reason: LiveEventResyncReason;
  originBootId?: string;
  createdAt?: string;
}): CompanyLiveResyncSignal {
  const signal: CompanyLiveResyncSignal = {
    companyId: input.companyId,
    reason: input.reason,
    ...(input.originBootId ? { originBootId: input.originBootId } : {}),
    createdAt: input.createdAt && input.createdAt.length > 0 ? input.createdAt : new Date().toISOString(),
  };

  if (signal.companyId === "*") {
    for (const listeners of [...companyResyncListeners.values()]) {
      for (const listener of [...listeners]) {
        listener(signal);
      }
    }
    for (const listener of [...globalResyncListeners]) {
      listener(signal);
    }
    return signal;
  }

  const scoped = companyResyncListeners.get(signal.companyId);
  if (scoped) {
    for (const listener of [...scoped]) {
      listener(signal);
    }
  }
  for (const listener of [...globalResyncListeners]) {
    listener(signal);
  }
  return signal;
}

export function subscribeCompanyLiveEvents(companyId: string, listener: LiveEventListener) {
  emitter.on(companyId, listener);
  return () => emitter.off(companyId, listener);
}

export function subscribeGlobalLiveEvents(listener: LiveEventListener) {
  emitter.on("*", listener);
  return () => emitter.off("*", listener);
}

/**
 * Internal process-wide observation of company-scoped events. This is kept
 * distinct from the public/global `*` stream so company subscriptions and
 * global instance events retain their existing routing semantics.
 */
export function subscribeAllCompanyLiveEvents(listener: LiveEventListener) {
  emitter.on(allCompanyEvents, listener);
  return () => emitter.off(allCompanyEvents, listener);
}

export function subscribeCompanyLivePublications(listener: CompanyPublicationListener) {
  const publications = publicationEmitter ??= new EventEmitter().setMaxListeners(0);
  publications.on("publication", listener);
  return () => {
    publications.off("publication", listener);
    if (publicationEmitter === publications && !publications.listenerCount("publication")) publicationEmitter = undefined;
  };
}

/**
 * Subscribe only to events published locally by this process (both company and
 * global `*` events). Remote peer events ingested via `ingestRemoteLiveEvent`
 * never reach these listeners.
 */
export function subscribeLocalOutboundLiveEvents(listener: LiveEventListener) {
  localOutboundListeners.add(listener);
  return () => {
    localOutboundListeners.delete(listener);
  };
}

export function hasLocalOutboundLiveEventListeners(): boolean {
  return localOutboundListeners.size > 0;
}

/**
 * Subscribe to local resync signals for a specific company (also receiving `*`
 * wildcard resync signals) or subscribe to `"*"` to observe all resync signals.
 */
export function subscribeCompanyResyncSignals(companyId: string, listener: CompanyLiveResyncListener) {
  if (companyId === "*") {
    globalResyncListeners.add(listener);
    return () => {
      globalResyncListeners.delete(listener);
    };
  }
  let listeners = companyResyncListeners.get(companyId);
  if (!listeners) {
    listeners = new Set();
    companyResyncListeners.set(companyId, listeners);
  }
  listeners.add(listener);
  return () => {
    const current = companyResyncListeners.get(companyId);
    if (!current) return;
    current.delete(listener);
    if (current.size === 0) {
      companyResyncListeners.delete(companyId);
    }
  };
}
