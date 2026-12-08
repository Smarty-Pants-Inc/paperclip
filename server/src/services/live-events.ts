import { EventEmitter } from "node:events";
import { afterTransactionCommit } from "@paperclipai/db";
import type { LiveEvent, LiveEventType } from "@paperclipai/shared";

type LiveEventPayload = Record<string, unknown>;
type LiveEventListener = (event: LiveEvent) => void;
export type LiveEventSource = { activityId: string } | { runEventId: number };
type CompanyPublicationListener = (event: LiveEvent, source?: LiveEventSource) => void;

const emitter = new EventEmitter();
emitter.setMaxListeners(0);
const allCompanyEvents = Symbol("all-company-live-events");
const companyPublications = Symbol("company-live-publications");

let nextEventId = 0;

function toLiveEvent(input: {
  companyId: string;
  type: LiveEventType;
  payload?: LiveEventPayload;
}): LiveEvent {
  nextEventId += 1;
  return {
    id: nextEventId,
    companyId: input.companyId,
    type: input.type,
    createdAt: new Date().toISOString(),
    payload: input.payload ?? {},
  };
}

export function publishLiveEvent(input: {
  companyId: string;
  type: LiveEventType;
  payload?: LiveEventPayload;
}, source?: LiveEventSource) {
  const event = toLiveEvent(input);
  emitter.emit(input.companyId, event);
  emitter.emit(allCompanyEvents, event);
  if (emitter.listenerCount(companyPublications) > 0) {
    afterTransactionCommit(() => emitter.emit(companyPublications, event, source));
  }
  return event;
}

export function publishGlobalLiveEvent(input: {
  type: LiveEventType;
  payload?: LiveEventPayload;
}) {
  const event = toLiveEvent({ companyId: "*", type: input.type, payload: input.payload });
  emitter.emit("*", event);
  return event;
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
  emitter.on(companyPublications, listener);
  return () => emitter.off(companyPublications, listener);
}
