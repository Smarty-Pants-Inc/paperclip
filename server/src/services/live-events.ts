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
let publicationEmitter: EventEmitter | undefined;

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
  const publications = publicationEmitter ??= new EventEmitter().setMaxListeners(0);
  publications.on("publication", listener);
  return () => {
    publications.off("publication", listener);
    if (publicationEmitter === publications && !publications.listenerCount("publication")) publicationEmitter = undefined;
  };
}
