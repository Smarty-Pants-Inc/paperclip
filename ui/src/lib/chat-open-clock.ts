import type { QueryClient } from "@tanstack/react-query";
import { isAgentChatRoute } from "@/hooks/useChatInitialLoadSettled";
import { browserBuildCommit } from "./build-commit";
import { isRestoredSavedRead } from "./persisted-query-cache";

// The agent chat page times its own opens and keeps the numbers in this
// browser only. Nothing here is sent anywhere: the records live in
// localStorage and the profile page shows them to the person who opened the
// chat (ChatOpenTimesSection).
//
// One open runs from its start to the newest message from the server in view:
// - start: navigation start (time 0) for a page load, or the event time of
//   the history change of an open inside the app (a link, a button, or a
//   back/forward step in this document);
// - shown: the first frame in which the conversation is drawn, from whatever
//   the page had (the saved copy or a read of this open);
// - newest: the first frame in which the conversation is drawn and every
//   comment read on the page came from the server in this page session, so no
//   message is from the saved copy. It equals `shown` when the first frame
//   already had the server's messages.
// An open that has not ended within OPEN_DEADLINE_MS, whose tab was hidden,
// that another navigation replaced, that the person typed into before the
// conversation was drawn, or of a chat with no conversation yet, is not
// recorded.

export const CHAT_OPEN_TIMES_STORAGE_KEY = "paperclip:chat-open-times:v1";
export const CHAT_OPEN_TIMES_MAX_RECORDS = 100;
const OPEN_DEADLINE_MS = 60_000;

export type ChatOpenKind = "new-page" | "refresh" | "back-forward" | "in-app";

export interface ChatOpenRecord {
  /** When the open started (ISO 8601, this computer's clock). */
  at: string;
  kind: ChatOpenKind;
  /** The conversation was first drawn from the saved copy. */
  savedCopy: boolean;
  /** Page loads only: the main script came from the browser's cache; null when unknown or in-app. */
  codeCached: boolean | null;
  /** The build commit the page was loaded with. */
  build: string | null;
  /** The build differs from the previous record's; null when there is no previous record. */
  newBuild: boolean | null;
  /** Page loads only: ms until the server answered who is signed in. */
  signedInMs: number | null;
  /** ms until the conversation was first drawn. */
  shownMs: number;
  /** ms until the newest message from the server was drawn. */
  newestMs: number;
}

type PendingOpen = {
  id: number;
  kind: ChatOpenKind;
  start: number;
  startedAtEpochMs: number;
  pathname: string;
  shownAt: number | null;
  savedCopy: boolean;
  cancelCleanup: (() => void) | null;
};

const listeners = new Set<() => void>();
let queryClient: QueryClient | null = null;
let pending: PendingOpen | null = null;
let nextOpenId = 1;
let started = false;

function now(): number {
  return performance.now();
}

function storage(): Storage | null {
  try {
    return typeof window === "undefined" ? null : window.localStorage;
  } catch {
    return null;
  }
}

function isRecord(value: unknown): value is ChatOpenRecord {
  if (!value || typeof value !== "object") return false;
  const record = value as Record<string, unknown>;
  return typeof record.at === "string" && typeof record.kind === "string" &&
    typeof record.shownMs === "number" && typeof record.newestMs === "number";
}

/** The records kept in this browser, oldest first. */
export function readChatOpenTimes(): ChatOpenRecord[] {
  const raw = storage()?.getItem(CHAT_OPEN_TIMES_STORAGE_KEY);
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter(isRecord) : [];
  } catch {
    return [];
  }
}

export function clearChatOpenTimes(): void {
  try {
    storage()?.removeItem(CHAT_OPEN_TIMES_STORAGE_KEY);
  } catch {
    // Storage can be unavailable (private mode, quota); nothing to clear then.
  }
  notify();
}

export function subscribeChatOpenTimes(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function notify(): void {
  for (const listener of [...listeners]) listener();
}

function save(record: ChatOpenRecord): void {
  const records = [...readChatOpenTimes(), record].slice(-CHAT_OPEN_TIMES_MAX_RECORDS);
  try {
    storage()?.setItem(CHAT_OPEN_TIMES_STORAGE_KEY, JSON.stringify(records));
  } catch {
    // A full or blocked storage loses this record; the page itself is unaffected.
    return;
  }
  notify();
}

function cancelPending(): void {
  pending?.cancelCleanup?.();
  pending = null;
}

function begin(kind: ChatOpenKind, start: number, pathname: string): void {
  cancelPending();
  if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
  const open: PendingOpen = {
    id: nextOpenId++,
    kind,
    start,
    startedAtEpochMs: performance.timeOrigin + start,
    pathname,
    shownAt: null,
    savedCopy: false,
    cancelCleanup: null,
  };
  const deadline = window.setTimeout(() => {
    if (pending?.id === open.id) cancelPending();
  }, OPEN_DEADLINE_MS);
  open.cancelCleanup = () => window.clearTimeout(deadline);
  pending = open;
}

function afterTwoFrames(callback: () => void): () => void {
  let second: number | null = null;
  const first = requestAnimationFrame(() => {
    second = requestAnimationFrame(callback);
  });
  return () => {
    cancelAnimationFrame(first);
    if (second !== null) cancelAnimationFrame(second);
  };
}

/** Whether the comment reads on the page all came from the server in this page session. */
function commentsFromServer(client: QueryClient): { any: boolean; fromServer: boolean } {
  const queries = client.getQueryCache().findAll({ queryKey: ["issues", "comments"], type: "active" });
  const loaded = queries.filter((query) => query.state.data !== undefined);
  return {
    any: loaded.length > 0,
    fromServer: loaded.length > 0 && loaded.every((query) => !isRestoredSavedRead(client, query.queryKey)),
  };
}

function hardLoadFacts(): { codeCached: boolean | null; signedInMs: number | null } {
  let codeCached: boolean | null = null;
  let signedInMs: number | null = null;
  try {
    const script = document.querySelector<HTMLScriptElement>('script[type="module"][src*="/assets/index-"]');
    const entry = script ? performance.getEntriesByName(script.src)[0] as PerformanceResourceTiming | undefined : undefined;
    if (entry && entry.decodedBodySize > 0) codeCached = entry.transferSize === 0;
    const session = performance.getEntriesByType("resource")
      .find((item) => item.name.includes("/api/auth/get-session")) as PerformanceResourceTiming | undefined;
    if (session && session.responseEnd > 0) signedInMs = Math.round(session.responseEnd);
  } catch {
    // Resource timing is optional; the open is still recorded.
  }
  return { codeCached, signedInMs };
}

function finish(open: PendingOpen, newestAt: number): void {
  if (pending?.id !== open.id || open.shownAt === null) return;
  cancelPending();
  if (document.visibilityState === "hidden") return;
  const previous = readChatOpenTimes().at(-1);
  const build = browserBuildCommit();
  const loadFacts = open.kind === "in-app" ? { codeCached: null, signedInMs: null } : hardLoadFacts();
  save({
    at: new Date(open.startedAtEpochMs).toISOString(),
    kind: open.kind,
    savedCopy: open.savedCopy,
    codeCached: loadFacts.codeCached,
    build,
    newBuild: previous ? (previous.build ?? null) !== build : null,
    signedInMs: loadFacts.signedInMs,
    shownMs: Math.max(0, Math.round(open.shownAt - open.start)),
    newestMs: Math.max(0, Math.round(newestAt - open.start)),
  });
}

function waitForServerComments(open: PendingOpen, client: QueryClient): void {
  let cancelFrames: (() => void) | null = null;
  const unsubscribe = client.getQueryCache().subscribe(() => {
    if (cancelFrames || pending?.id !== open.id) return;
    if (!commentsFromServer(client).fromServer) return;
    cancelFrames = afterTwoFrames(() => finish(open, now()));
  });
  const previousCleanup = open.cancelCleanup;
  open.cancelCleanup = () => {
    previousCleanup?.();
    unsubscribe();
    cancelFrames?.();
  };
}

/**
 * The chat's conversation was revealed (TaskChatThread). The open's `shown`
 * time is the frame after it paints.
 */
export function noteChatConversationShown(): void {
  const open = pending;
  if (!open || open.shownAt !== null || !queryClient) return;
  if (typeof window === "undefined" || !isAgentChatRoute(window.location.pathname)) return;
  const client = queryClient;
  open.shownAt = -1;
  const cancelFrames = afterTwoFrames(() => {
    if (pending?.id !== open.id) return;
    open.shownAt = now();
    const comments = commentsFromServer(client);
    // A chat with no conversation yet (a new, empty chat) has no messages to
    // wait for; its open is not timed.
    if (!comments.any) {
      cancelPending();
      return;
    }
    open.savedCopy = !comments.fromServer;
    if (comments.fromServer) finish(open, open.shownAt);
    else waitForServerComments(open, client);
  });
  const previousCleanup = open.cancelCleanup;
  open.cancelCleanup = () => {
    previousCleanup?.();
    cancelFrames();
  };
}

function navigationKind(): ChatOpenKind {
  const entry = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
  if (entry?.type === "reload") return "refresh";
  if (entry?.type === "back_forward") return "back-forward";
  return "new-page";
}

function pathnameOf(url: string | URL | null | undefined): string | null {
  if (url === null || url === undefined) return window.location.pathname;
  try {
    const parsed = new URL(String(url), window.location.href);
    return parsed.origin === window.location.origin ? parsed.pathname : null;
  } catch {
    return null;
  }
}

let navigatedInDocument = false;
let documentOpenStarted = false;

/**
 * React Router commits a navigation after any lazy route code has loaded. The
 * history entry changes first, when the person acts, so an open inside the app
 * starts at the history change, whatever control made it (a link, a button).
 */
function onHistoryChange(kind: "push" | "replace", url: string | URL | null | undefined, before: string): void {
  const pathname = pathnameOf(url);
  if (pathname === null) return;
  const toChat = isAgentChatRoute(pathname);
  if (kind === "replace") {
    // A redirect continues the open that is waiting; it does not start another.
    if (pending) {
      if (toChat) pending.pathname = pathname;
      else cancelPending();
      return;
    }
    // A page load that redirects to a chat before any navigation is that chat's page load.
    if (toChat && !navigatedInDocument && !documentOpenStarted) beginDocumentOpen(pathname);
    return;
  }
  navigatedInDocument = true;
  // A change of the query or hash only is not a new page.
  if (pathname === before) return;
  if (toChat) begin("in-app", now(), pathname);
  else cancelPending();
}

function trackHistoryChanges(): void {
  const history = window.history;
  const push = history.pushState;
  const replace = history.replaceState;
  history.pushState = function pushState(this: History, ...args: Parameters<History["pushState"]>) {
    const before = window.location.pathname;
    const result = push.apply(this, args);
    onHistoryChange("push", args[2], before);
    return result;
  };
  history.replaceState = function replaceState(this: History, ...args: Parameters<History["replaceState"]>) {
    const before = window.location.pathname;
    const result = replace.apply(this, args);
    onHistoryChange("replace", args[2], before);
    return result;
  };
}

function onPopState(event: PopStateEvent): void {
  navigatedInDocument = true;
  const pathname = window.location.pathname;
  // Back or forward inside this document is an open inside the app.
  if (isAgentChatRoute(pathname)) begin("in-app", event.timeStamp || now(), pathname);
  else cancelPending();
}

function onInput(): void {
  // Typing text before the conversation is drawn (for example a first message
  // in a new, empty chat) means the person is not waiting for the page to
  // load. Keys that type nothing (Tab, arrows, shortcuts) fire no input event.
  if (pending && pending.shownAt === null) cancelPending();
}

function onVisibilityChange(): void {
  if (document.visibilityState === "hidden") cancelPending();
}

function beginDocumentOpen(pathname: string): void {
  documentOpenStarted = true;
  begin(navigationKind(), 0, pathname);
}

/** Starts timing chat opens in this tab. A page load of a chat is timed from navigation start. */
export function startChatOpenClock(client: QueryClient): void {
  queryClient = client;
  if (started || typeof window === "undefined" || typeof performance === "undefined") return;
  started = true;
  if (isAgentChatRoute(window.location.pathname)) beginDocumentOpen(window.location.pathname);
  trackHistoryChanges();
  window.addEventListener("popstate", onPopState);
  document.addEventListener("input", onInput, true);
  document.addEventListener("visibilitychange", onVisibilityChange);
}
