import { appendOpen, chatOpen } from "./open-timing-store.fork";

const QUIET_MS = 2_000;
const DEADLINE_MS = 30_000;
const MISSING = -1;

function visible(element: Element) {
  return !element.closest('[inert],[aria-hidden="true"]') &&
    element.checkVisibility({ opacityProperty: true, visibilityProperty: true });
}

function usable(input: HTMLElement) {
  if (!visible(input) || input.closest('[aria-disabled="true"],[aria-readonly="true"],[disabled],[readonly]')) return false;
  if (!input.isContentEditable && !(input instanceof HTMLTextAreaElement)) return false;
  const rect = input.getBoundingClientRect();
  return rect.width > 0 && rect.height > 0 && rect.right > 0 && rect.left < innerWidth &&
    rect.bottom > 0 && rect.top < innerHeight;
}

function newestInView(body: Element | null, viewport: Element, dock: Element | null) {
  if (!body || !visible(body)) return false;
  const message = body.getBoundingClientRect();
  const view = viewport.getBoundingClientRect();
  const header = viewport.querySelector("[data-pinned-thread-header]");
  const left = Math.max(0, message.left, view.left);
  const right = Math.min(innerWidth, message.right, view.right);
  const top = Math.max(0, message.top, view.top, header?.getBoundingClientRect().bottom ?? 0);
  const bottom = Math.min(innerHeight, message.bottom, view.bottom, dock?.getBoundingClientRect().top ?? innerHeight);
  // A tall reply need not fit. A sheet covering the intersection is not a visible reply.
  return right > left && bottom > top && body.contains(document.elementFromPoint((left + right) / 2, (top + bottom) / 2));
}

function classicBody(viewport: Element) {
  const list = viewport.querySelector<HTMLElement>('[data-testid="issue-chat-thread-virtualizer"]');
  // A virtual slice can end well before the newest message. Never substitute its last row.
  const message = '[data-testid="issue-chat-message-row"]:is([data-message-role="user"],[data-message-role="assistant"])';
  const row = list
    ? list.querySelector(`[data-index="${Number(list.dataset.virtualCount) - 1}"] ${message}`)
    : Array.from(viewport.querySelectorAll(message)).at(-1);
  return row?.querySelector(".paperclip-markdown") ?? null;
}

function observeOpen(chat: boolean, reload: boolean) {
  const initialPath = location.pathname;
  let newest = MISSING;
  let editable = MISSING;
  let count = MISSING;
  let total = MISSING;
  let longest = MISSING;
  let lastWork = 0;
  let frame = 0;
  let timer = 0;
  let stopped = false;
  let settling = false;
  let observer: PerformanceObserver | undefined;

  function record(entries: PerformanceEntry[]) {
    for (const { entryType, startTime, duration } of entries) {
      lastWork = Math.max(lastWork, startTime + duration);
      if (entryType === "longtask") {
        count++;
        total += duration;
        longest = Math.max(longest, duration);
      }
    }
  }

  function cancel() {
    stopped = true;
    cancelAnimationFrame(frame);
    clearTimeout(timer);
    observer?.disconnect();
    document.removeEventListener("visibilitychange", cancel);
    window.removeEventListener("pagehide", cancel);
    window.removeEventListener("popstate", cancel);
  }

  function finish() {
    if (stopped || document.hidden || location.pathname !== initialPath) return cancel();
    if (observer) record(observer.takeRecords());
    const remaining = Math.min(DEADLINE_MS, lastWork + QUIET_MS) - performance.now();
    if (remaining > 0) {
      timer = window.setTimeout(finish, remaining);
      return;
    }
    cancel();
    if (settling) appendOpen(chat, reload, newest, editable, count, total, longest);
  }

  function sample() {
    if (stopped || location.pathname !== initialPath) return cancel();
    const now = performance.now();
    // History and the dock are siblings. A loading shell is not an editable composer.
    const thread = document.querySelector('[data-testid="task-chat-thread"]');
    const viewport = thread
      ? thread.querySelector(':scope > [aria-busy="false"] [data-testid="task-chat-scroller"]')
      : document.querySelector('[data-testid="thread-viewport"]');
    const dock = thread
      ? thread.querySelector('[data-testid="task-chat-composer-dock"]')
      : document.querySelector('[data-testid="issue-chat-composer"]');
    if (editable === MISSING && dock) {
      const inputs = dock.querySelectorAll<HTMLElement>(thread
        ? '[data-testid="task-chat-composer-input"] :is(textarea,[contenteditable="true"]),textarea[data-testid="task-chat-composer-input"]'
        : 'textarea,[contenteditable="true"]');
      if (Array.from(inputs).some(usable)) editable = now;
    }
    if (newest === MISSING && viewport) {
      const body = thread ? viewport.querySelector('[data-conversation-text][data-newest]') : classicBody(viewport);
      if (newestInView(body, viewport, dock)) newest = now;
    }
    // Content paint starts the quiet window for empty, anchored or read-only pages.
    // Keep checking missing milestones in that window: the editor can mount later.
    const ready = newest !== MISSING && editable !== MISSING;
    if (!settling && (ready || performance.getEntriesByName("issue-detail:content-paint", "mark").length > 0)) {
      settling = true;
      lastWork = Math.max(lastWork, now);
      clearTimeout(timer);
      finish();
    }
    lastWork = Math.max(lastWork, newest, editable);
    if (!ready && !stopped) frame = requestAnimationFrame(sample);
  }

  if (typeof PerformanceObserver !== "undefined") {
    observer = new PerformanceObserver(list => record(list.getEntries()));
    if (PerformanceObserver.supportedEntryTypes?.includes("longtask")) {
      observer.observe({ type: "longtask", buffered: true });
      count = total = longest = 0;
    }
    observer.observe({ type: "resource", buffered: true });
  }
  document.addEventListener("visibilitychange", cancel);
  window.addEventListener("pagehide", cancel);
  window.addEventListener("popstate", cancel);
  timer = window.setTimeout(finish, Math.max(0, DEADLINE_MS - performance.now()));
  frame = requestAnimationFrame(sample);
}

// Run once in the document head. No history patches, SPA re-arming or BFCache restart.
Object.assign(window, { chatOpen });
const navigation = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
if (!document.hidden && window === window.top && (navigation?.type === "navigate" || navigation?.type === "reload")) {
  const route = /^\/(?:[^/]+\/)?(chats|issues)\/[^/]+\/?$/.exec(location.pathname)?.[1];
  if (route && !(route === "issues" && /\/(all|active|backlog|done|recent)\/?$/.test(location.pathname))) {
    observeOpen(route === "chats", navigation.type === "reload");
  }
}
