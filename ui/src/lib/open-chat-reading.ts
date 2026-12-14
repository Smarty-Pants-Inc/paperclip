import { useSyncExternalStore } from "react";

/**
 * The chat the person has open and is reading at its latest message. A reply
 * that arrives there is read as it lands, so unread counts leave that chat out
 * until the person scrolls away from the latest message.
 */
let openChatId: string | null = null;
let atLatest = false;
const listeners = new Set<() => void>();

function notify() {
  for (const listener of listeners) listener();
}

export function setOpenChat(id: string | null) {
  if (openChatId === id) return;
  openChatId = id;
  if (id === null) atLatest = false;
  notify();
}

export function setOpenChatAtLatest(id: string, value: boolean) {
  if (openChatId !== id || atLatest === value) return;
  atLatest = value;
  notify();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  document.addEventListener("visibilitychange", listener);
  return () => {
    listeners.delete(listener);
    document.removeEventListener("visibilitychange", listener);
  };
}

function snapshot() {
  return openChatId && atLatest && document.visibilityState === "visible" ? openChatId : null;
}

/** The id of the open chat read at its latest message, or null. */
export function useChatReadAtLatest(): string | null {
  return useSyncExternalStore(subscribe, snapshot, () => null);
}
