import { useSyncExternalStore } from "react";
import type { Issue } from "@paperclipai/shared";
import { getPageVisibility, subscribePageVisibility } from "./page-visibility";

/** A thread is at its latest message when its bottom is within this distance. */
export const CHAT_READ_BOTTOM_TOLERANCE_PX = 1;

/**
 * Whether a read receipt is due in this chat thread: the page is visible and
 * focused, and the thread is scrolled to its latest message. The read receipt
 * writer and the unread counts both use this one rule.
 */
export function chatReadReceiptDue(viewport: HTMLElement): boolean {
  return getPageVisibility().focused && viewport.isConnected &&
    viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight <= CHAT_READ_BOTTOM_TOLERANCE_PX;
}

let openChat: { id: string; viewport: HTMLElement } | null = null;
let dueChatId: string | null = null;
const listeners = new Set<() => void>();

function update() {
  const next = openChat && chatReadReceiptDue(openChat.viewport) ? openChat.id : null;
  if (next === dueChatId) return;
  dueChatId = next;
  for (const listener of listeners) listener();
}

/** One ResizeObserver per thread, on the BORDER boxes of the thread and its scroll body: the
 * Coordinator dock grows the scroll body's bottom padding, which no content box shows. */
const layouts = new Map<HTMLElement, { observer: ResizeObserver; callbacks: Set<() => void> }>();

/** Call `callback` in the same frame as any size change of the thread or its scroll body. */
export function observeThreadLayout(viewport: HTMLElement, callback: () => void): () => void {
  if (typeof ResizeObserver === "undefined") return () => {};
  let entry = layouts.get(viewport);
  if (!entry) {
    const callbacks = new Set<() => void>();
    const observer = new ResizeObserver(() => { for (const fn of callbacks) fn(); });
    observer.observe(viewport, { box: "border-box" });
    for (const child of Array.from(viewport.children)) observer.observe(child, { box: "border-box" });
    entry = { observer, callbacks };
    layouts.set(viewport, entry);
  }
  const current = entry;
  current.callbacks.add(callback);
  return () => {
    current.callbacks.delete(callback);
    if (current.callbacks.size === 0) { current.observer.disconnect(); layouts.delete(viewport); }
  };
}

/**
 * Track the open chat's thread. Its receipt state is read again when the
 * thread scrolls, when focus or visibility changes, and in the same frame as
 * a size change of the thread or its scroll body (a growing draft in the
 * dock moves the bottom without a scroll).
 */
export function watchOpenChat(id: string, viewport: HTMLElement): () => void {
  openChat = { id, viewport };
  viewport.addEventListener("scroll", update, { passive: true });
  const unsubscribe = subscribePageVisibility(update);
  const unobserve = observeThreadLayout(viewport, update);
  update();
  return () => {
    viewport.removeEventListener("scroll", update);
    unsubscribe();
    unobserve();
    if (openChat?.viewport === viewport) openChat = null;
    update();
  };
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}

/** The id of the open chat whose read receipt is due, or null. */
export function useOpenChatReadDue(): string | null {
  return useSyncExternalStore(subscribe, () => dueChatId, () => null);
}

/**
 * The chat list as the person sees it: the open chat whose read receipt is
 * due is read, so no unread count or dot includes it.
 */
export function withOpenChatRead(chats: Issue[], dueId: string | null): Issue[] {
  if (!dueId) return chats;
  return chats.map(chat => chat.id === dueId && (chat.isUnreadForMe || chat.unreadMessageCount)
    ? { ...chat, isUnreadForMe: false, unreadMessageCount: 0 } : chat);
}
