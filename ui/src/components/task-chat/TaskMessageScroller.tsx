import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { readThreadScrollAnchor, refreshThreadScrollAnchor, threadScrollAnchorDelta, type ThreadScrollAnchor } from "./scroll-anchor";
import { cn } from "@/lib/utils";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import { ArrowDown } from "lucide-react";
import { parseCssTimeMs } from "./motion-tokens";
import { taskChatHashAnchor, useTaskChatScrollNavigation } from "./scroll-navigation";
import { useTranscriptEntryFocus } from "./TranscriptEntryFocus";
import { TaskChatReaderAwayProvider } from "./reader-position";

const PIN_THRESHOLD_PX = 48;
const SCROLL_KEYS = new Set(["ArrowUp", "ArrowDown", "PageUp", "PageDown", "Home", "End"]);
const EARLIER_HISTORY_KEYS = new Set(["ArrowUp", "PageUp", "Home"]);
const INTERACTIVE_TRANSCRIPT_TARGET = [
  "a", "button", "input", "textarea", "select", "label", "summary", "iframe",
  "audio[controls]", "video[controls]", "[tabindex]", "[contenteditable]:not([contenteditable='false'])",
  "[role='button']", "[role='link']", "[role='radio']", "[role='checkbox']", "[role='switch']",
  "[role='menuitem']", "[role='option']", "[role='tab']", "[role='textbox']", "[role='combobox']",
  "[data-markdown-image]",
].join(",");

/** Visibility lifecycle of the scroll-to-latest pill. */
type PillPhase = "hidden" | "in" | "out";

/**
 * True when animations are disabled (prefers-reduced-motion, or environments
 * without matchMedia such as jsdom). In that case the pill's exit animation
 * never fires animationend, so we must unmount immediately.
 */
function motionDisabled(): boolean {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") return true;
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

export interface ScrollingHistory {
  hasMore: boolean;
  loading: boolean;
  error?: boolean;
  load: () => unknown;
}

interface TaskMessageScrollerProps {
  scrollingHistory?: ScrollingHistory;
  transcriptKind?: "task" | "agent";
  entryFocusBlocked?: boolean;
  children: ReactNode;
  /** Value that changes whenever content that could grow the thread updates. */
  contentKey: unknown;
  /** Identifies the reader's latest send; one made near latest is followed. */
  followKey?: unknown;
  className?: string;
}

/**
 * Scroll container that owns the redesign's auto-follow vs. hold-position rule.
 *
 * Explicit rule: while the viewport is pinned to the bottom (within a small
 * threshold) new content auto-follows with INSTANT scroll; the moment the user
 * scrolls up we hold their position and surface a scroll-to-latest pill
 * instead of yanking them down.
 *
 * Re-follow is easing-aware: clicking the pill glides down smoothly, and while
 * that glide is in flight (`easingRef`) the scroll handler must not unpin —
 * the smooth scroll fires intermediate scroll events that would otherwise
 * re-show the pill mid-glide (the known stick-to-bottom failure mode). Arrival
 * within the pin threshold re-pins and hides the pill; a wheel/touch during
 * the glide cancels it and treats the user as unpinned. Content-driven follow
 * while pinned stays instant, so no reflow/jump happens during streaming.
 */
export function TaskMessageScroller({ children, contentKey, followKey, className, scrollingHistory, transcriptKind, entryFocusBlocked = false }: TaskMessageScrollerProps) {
  const streamlined = useStreamlinedTaskChatPresentation();
  const navigation = useTaskChatScrollNavigation();
  const detailEntry = useTranscriptEntryFocus();
  const keyboardTranscript = transcriptKind !== undefined;
  const initialPositionApplied = useRef(false);
  const appliedNavigation = useRef({ key: navigation.key, hash: navigation.hash });
  const pendingHashTarget = useRef(taskChatHashAnchor(navigation.hash ?? ""));
  const ref = useRef<HTMLDivElement>(null);
  const anchorRef = useRef<ThreadScrollAnchor | null>(null);
  const pinnedRef = useRef(true);
  // The last scroll left a pinned reader short of the bottom, inside the pin threshold.
  const pinnedGapRef = useRef(false);
  // The same fact for the rows below: a reader who is not following keeps the work they are reading drawn.
  const [readerAway, setReaderAway] = useState(false);
  const setPinned = useCallback((value: boolean) => {
    pinnedRef.current = value;
    setReaderAway(!value);
  }, []);
  const followedKey = useRef(followKey);
  const readerBottom = useRef(0);
  const easingRef = useRef(false);
  const clientHeightRef = useRef<number | null>(null);
  const clientWidthRef = useRef<number | null>(null);
  const scrollbarIdleTimerRef = useRef<number | null>(null);
  const scrollbarIdleDelayRef = useRef<number | null>(null);
  const [pillPhase, setPillPhase] = useState<PillPhase>("hidden");
  const previousScrollTop = useRef(0);
  const previousScrollHeight = useRef(0);
  const touchStartY = useRef<number | null>(null);
  const requestingHistory = useRef(false);
  const upwardIntent = useRef(false);
  // Reader input (an upward wheel or key, focus moving inside the thread, touch
  // with its momentum, a scrollbar or pointer drag or page) is the only thing
  // that may move a pinned reader off the latest message. Our own follow-up
  // scrolls never end it: a smooth key or wheel scroll can start after one.
  // It ends when the input did not scroll, or when the reader's own scroll
  // comes to rest at the bottom.
  const readerScrolling = useRef(false);
  const readerMoved = useRef(false);
  const readerGesture = useRef<number | "touch" | null>(null);
  const scrollEvents = useRef(0);
  const releasePointer = useRef<(() => void) | null>(null);
  const startReaderInput = useCallback(() => {
    readerScrolling.current = true;
    readerMoved.current = false;
  }, []);
  const endReaderInput = useCallback(() => {
    readerScrolling.current = false;
    readerMoved.current = false;
  }, []);
  // After a gesture or focus move: if nothing scrolled by the next frame, the
  // input did not scroll; if the thread is resting at the bottom, the reader is
  // back. Momentum or a smooth scroll in flight keeps the input until it ends.
  const settleReaderInputNextFrame = useCallback(() => {
    const events = scrollEvents.current;
    requestAnimationFrame(() => {
      if (readerGesture.current !== null || !readerScrolling.current) return;
      if (!readerMoved.current) endReaderInput();
      else if (scrollEvents.current === events && pinnedRef.current) endReaderInput();
    });
  }, [endReaderInput]);
  const requestEarlierHistory = useCallback(() => {
    upwardIntent.current = false;
    if (!initialPositionApplied.current || !navigation.ready || !scrollingHistory?.hasMore
      || scrollingHistory.loading || scrollingHistory.error || requestingHistory.current) return;
    requestingHistory.current = true;
    const el = ref.current;
    if (el?.clientHeight) {
      const rect = el.getBoundingClientRect();
      setPinned(false);
      anchorRef.current = readThreadScrollAnchor(el, rect.top, rect.bottom);
      navigation.remember(el.scrollTop, anchorRef.current, false);
    }
    Promise.resolve().then(() => scrollingHistory.load()).catch(() => {}).finally(() => {
      requestingHistory.current = false;
    });
  }, [navigation.key, navigation.hash, navigation.ready, scrollingHistory]);

  const showScrollbarWhileScrolling = useCallback(() => {
    const el = ref.current;
    if (!el) return;
    if (el.dataset.scrollActive !== "true") el.dataset.scrollActive = "true";
    if (scrollbarIdleTimerRef.current !== null) {
      window.clearTimeout(scrollbarIdleTimerRef.current);
    }
    const idleDelay = scrollbarIdleDelayRef.current ?? parseCssTimeMs(
      getComputedStyle(document.documentElement).getPropertyValue("--motion-scrollbar-idle-delay"),
    );
    scrollbarIdleDelayRef.current = idleDelay;
    scrollbarIdleTimerRef.current = window.setTimeout(() => {
      delete el.dataset.scrollActive;
      scrollbarIdleTimerRef.current = null;
      scrollbarIdleDelayRef.current = null;
    }, idleDelay);
  }, []);

  useLayoutEffect(() => {
    if (!navigation.initialScrollActive) return;
    // Scroll events normally arm the idle timer before this frame. Still let
    // the prearmed thumb expire if layout clamping produced no scroll event.
    const frame = requestAnimationFrame(() => {
      if (ref.current?.dataset.scrollActive === "true" && scrollbarIdleTimerRef.current === null) showScrollbarWhileScrolling();
    });
    return () => cancelAnimationFrame(frame);
  }, [navigation.initialScrollActive, showScrollbarWhileScrolling]);

  const showPill = useCallback(() => {
    setPillPhase("in");
  }, []);

  const hidePill = useCallback(() => {
    // Keep rendering through the exit animation; unmount on animationend.
    // Without animations (reduced motion / no matchMedia) unmount immediately.
    setPillPhase((phase) => (phase === "hidden" ? phase : motionDisabled() ? "hidden" : "out"));
  }, []);

  const isPinned = useCallback((threshold = PIN_THRESHOLD_PX) => {
    const el = ref.current;
    if (!el) return true;
    return el.scrollHeight - el.scrollTop - el.clientHeight <= threshold;
  }, []);

  const scrollToBottom = useCallback(() => {
    const el = ref.current;
    if (!el) return;
    el.scrollTop = el.scrollHeight; // instant, never smooth
  }, []);

  const followViewportResize = useCallback(() => {
    const el = ref.current;
    if (!el) return false;
    const previousClientHeight = clientHeightRef.current;
    const previousClientWidth = clientWidthRef.current;
    const nextClientHeight = el.clientHeight;
    clientHeightRef.current = nextClientHeight;
    clientWidthRef.current = el.clientWidth;
    if (previousClientWidth != null && previousClientWidth !== el.clientWidth && !pinnedRef.current) {
      const top = el.getBoundingClientRect().top;
      const delta = threadScrollAnchorDelta(el, anchorRef.current, top);
      if (delta) {
        el.scrollTop += delta;
        // Our own width compensation is not a reader scroll: don't let its
        // scroll event recapture the reading anchor from the new layout.
        previousScrollTop.current = el.scrollTop;
      }
      refreshThreadScrollAnchor(el, anchorRef.current, top);
      return true;
    }
    if (
      previousClientHeight == null ||
      previousClientHeight <= 0 ||
      previousClientHeight === nextClientHeight ||
      !pinnedRef.current
    ) {
      return false;
    }
    scrollToBottom();
    return true;
  }, [scrollToBottom]);

  const rememberAnchor = useCallback((capture = true) => {
    const el = ref.current;
    if (!el || el.clientHeight === 0) return;
    if (pinnedRef.current) {
      // Following the bottom needs only an offset, not a scan of every old row.
      anchorRef.current = null;
    } else if (capture) {
      const rect = el.getBoundingClientRect();
      anchorRef.current = readThreadScrollAnchor(el, rect.top, rect.bottom);
    }
    if (initialPositionApplied.current) navigation.remember(el.scrollTop, anchorRef.current, pinnedRef.current);
  }, [navigation.key, navigation.hash, navigation.ready]);

  const reconcileContent = useCallback(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    if (!el || el.clientHeight === 0) return;
    // Clicking latest is an explicit follow intent. If content or the composer
    // changes during its glide, finish at the new bottom instead of restoring
    // the old reading anchor and cancelling the browser's smooth scroll.
    if (easingRef.current) {
      easingRef.current = false;
      setPinned(true);
      hidePill();
    }
    if (pinnedRef.current) {
      scrollToBottom();
      pinnedGapRef.current = false;
    } else {
      const top = el.getBoundingClientRect().top;
      const delta = threadScrollAnchorDelta(el, anchorRef.current, top);
      if (delta) el.scrollTop += delta;
      refreshThreadScrollAnchor(el, anchorRef.current, top);
    }
    // Compensation preserves the existing reading anchor. Recapture only when
    // the reader scrolls or navigation selects a different position.
    rememberAnchor(false);
    previousScrollTop.current = el.scrollTop;
    previousScrollHeight.current = el.scrollHeight;
  }, [rememberAnchor, scrollToBottom, hidePill, navigation.ready]);

  const handleScroll = useCallback(() => {
    if (!navigation.ready || !ref.current?.clientHeight) return;
    const top = ref.current.scrollTop;
    const moved = top !== previousScrollTop.current;
    const scrollingUp = top < previousScrollTop.current;
    previousScrollTop.current = top;
    readerBottom.current = top + ref.current.clientHeight;
    scrollEvents.current += 1;
    // Our own follow-up scrolls are recorded before their event (moved is false).
    if (moved && readerScrolling.current) readerMoved.current = true;
    if (previousScrollHeight.current > 0 && pinnedRef.current && !scrollingUp && !upwardIntent.current &&
      ref.current.scrollHeight > previousScrollHeight.current) {
      reconcileContent();
      hidePill();
      return;
    }
    // The browser also scrolls up when it clamps the offset because the thread
    // was briefly shorter while layout was read. That is not the reader leaving
    // the latest message: stay pinned and follow the bottom again.
    if (scrollingUp && pinnedRef.current && !easingRef.current && !readerScrolling.current && readerGesture.current === null) {
      followViewportResize();
      reconcileContent();
      hidePill();
      return;
    }
    if ((scrollingUp || upwardIntent.current) && top <= 192 && !easingRef.current) requestEarlierHistory();
    showScrollbarWhileScrolling();
    // A growing composer shrinks this viewport. Some browsers dispatch the
    // resulting scroll event before ResizeObserver, so preserve the previous
    // pinned state here instead of mistaking the layout change for a user
    // scroll away from the bottom.
    if (followViewportResize()) {
      rememberAnchor(false);
      if (pinnedRef.current) hidePill();
      return;
    }
    const pinned = !requestingHistory.current && isPinned(scrollingUp || (!moved && !pinnedRef.current) ? 0 : PIN_THRESHOLD_PX);
    if (easingRef.current) {
      // Smooth re-follow in flight: intermediate scroll events must not
      // unpin/re-show the pill. Only act once we arrive within the threshold.
      if (pinned) {
        easingRef.current = false;
        setPinned(true);
        hidePill();
      }
      rememberAnchor(moved);
      return;
    }
    setPinned(pinned);
    pinnedGapRef.current = pinned && ref.current.scrollHeight - top - ref.current.clientHeight > 0;
    if (pinned) upwardIntent.current = false;
    if (pinned && moved && !scrollingUp && readerGesture.current === null) endReaderInput();
    rememberAnchor(moved);
    if (pinned) hidePill();
    else showPill();
  }, [
    rememberAnchor,
    followViewportResize,
    isPinned,
    hidePill,
    showPill,
    showScrollbarWhileScrolling,
    requestEarlierHistory,
    reconcileContent,
    endReaderInput,
    navigation.ready,
  ]);

  const handleJumpToLatest = useCallback(() => {
    pendingHashTarget.current = null;
    upwardIntent.current = false;
    endReaderInput();
    const el = ref.current;
    if (!el) return;
    if (isPinned(0)) {
      // Already at the bottom: no glide needed.
      setPinned(true);
      hidePill();
      return;
    }
    easingRef.current = true;
    if (typeof el.scrollTo === "function" && !motionDisabled()) {
      el.scrollTo({ top: el.scrollHeight, behavior: "smooth" });
    } else {
      // Environments without scrollTo (older jsdom): fall back to instant.
      el.scrollTop = el.scrollHeight;
      easingRef.current = false;
      setPinned(true);
      hidePill();
    }
  }, [isPinned, hidePill, endReaderInput]);

  // A user gesture during the smooth glide cancels the re-follow: stop
  // treating scroll events as easing and consider the user unpinned.
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const cancelEasing = () => {
      if (!easingRef.current) return;
      easingRef.current = false;
      setPinned(false);
      showPill();
    };
    el.addEventListener("wheel", cancelEasing, { passive: true });
    el.addEventListener("touchstart", cancelEasing, { passive: true });
    return () => {
      el.removeEventListener("wheel", cancelEasing);
      el.removeEventListener("touchstart", cancelEasing);
    };
  }, [showPill]);

  useEffect(() => () => {
    if (scrollbarIdleTimerRef.current !== null) {
      window.clearTimeout(scrollbarIdleTimerRef.current);
    }
    releasePointer.current?.();
  }, []);

  // A scroll sequence that the reader started has ended (momentum, a smooth
  // key or wheel scroll, a released drag). Resting at the bottom ends the input.
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const onScrollEnd = () => {
      if (readerGesture.current === null && readerScrolling.current && readerMoved.current && pinnedRef.current) endReaderInput();
    };
    el.addEventListener("scrollend", onScrollEnd);
    return () => el.removeEventListener("scrollend", onScrollEnd);
  }, [endReaderInput]);

  // Puts the thread where the reader left it, or at the target of its address. Until that is done, nothing is remembered
  // and no earlier message is loaded.
  const openAtPosition = useCallback(() => {
    const el = ref.current;
    if (!el || el.clientHeight === 0) return;
    const top = navigation.initialPosition(el, el.getBoundingClientRect().top, el.scrollTop, { restore: !initialPositionApplied.current });
    if (top !== null) {
      el.scrollTop = top;
      setPinned(isPinned());
      rememberAnchor();
      pendingHashTarget.current = null;
    }
    initialPositionApplied.current = true;
  }, [isPinned, rememberAnchor, setPinned, navigation.key, navigation.hash, navigation.ready]);

  useLayoutEffect(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    if (!el) return;
    clientHeightRef.current = el.clientHeight;
    clientWidthRef.current = el.clientWidth;
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(() => {
      // A thread that was mounted without a height (a phone lays its page out later) opens here, with its first height.
      if (!initialPositionApplied.current) openAtPosition();
      if (followViewportResize() && pinnedRef.current) hidePill();
      reconcileContent();
    });
    observer.observe(el);
    // The viewport itself does not resize when an image or historical row
    // grows. Observe the content too, before the browser paints it. Its border
    // box includes the bottom padding that reserves room for an overlaid
    // composer and status line: when they grow (a send's first status), a
    // pinned reader still follows, so the latest message is never left
    // underneath them.
    for (const child of el.children) observer.observe(child, { box: "border-box" });
    return () => observer.disconnect();
  }, [followViewportResize, hidePill, openAtPosition, reconcileContent, navigation.ready]);

  // Follow new content only when already pinned; otherwise hold position.
  // The observer above reports every size change before paint, so a commit that
  // changes no size reads no layout here for a reader who follows the bottom: only a
  // position to open, a hash target to reach and the reader's own send do. A reader
  // who holds a place reconciles on every content change, as before, because rows can
  // move without the thread's size changing. So does a pinned reader whom the last scroll left
  // short of the bottom (until the reconcile closes the gap), and any browser without an observer.
  useLayoutEffect(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    let reconcile = false;
    if (appliedNavigation.current.key !== navigation.key || appliedNavigation.current.hash !== navigation.hash) {
      appliedNavigation.current = { key: navigation.key, hash: navigation.hash };
      initialPositionApplied.current = false;
      pendingHashTarget.current = taskChatHashAnchor(navigation.hash ?? "");
      reconcile = true;
    }
    const target = pendingHashTarget.current ? document.getElementById(pendingHashTarget.current) : null;
    if (el && (!initialPositionApplied.current || (target && el.contains(target))) && el.clientHeight > 0) {
      openAtPosition();
      reconcile = true;
    }
    if (followKey && followedKey.current !== followKey) {
      followedKey.current = followKey;
      // Near latest (measured before it was added), the reader's own send is still followed.
      if (previousScrollHeight.current - readerBottom.current <= PIN_THRESHOLD_PX) setPinned(true);
      reconcile = true;
    }
    if (reconcile || !pinnedRef.current || pinnedGapRef.current || typeof ResizeObserver === "undefined") reconcileContent();
  }, [contentKey, followKey, openAtPosition, reconcileContent, navigation.key, navigation.hash, navigation.ready]);

  // History status can insert or remove a row that the observer above does not watch.
  useLayoutEffect(reconcileContent, [scrollingHistory?.hasMore, scrollingHistory?.loading, scrollingHistory?.error]);

  useLayoutEffect(() => {
    const el = ref.current;
    // The viewport height is the observer's last report: no layout is read here.
    if (keyboardTranscript && el && (clientHeightRef.current ?? 0) > 0 && navigation.ready && navigation.pathname) {
      return detailEntry?.register(el, navigation.pathname, entryFocusBlocked);
    }
  }, [contentKey, detailEntry, entryFocusBlocked, navigation.pathname, navigation.ready, keyboardTranscript]);

  return (
    <TaskChatReaderAwayProvider value={readerAway}>
    <div className="relative min-h-0 flex-1">
      <div
        ref={ref}
        onScroll={handleScroll}
        onPointerDown={event => {
          pendingHashTarget.current = null;
          // Touch has its own start and end below (panning cancels the pointer).
          if (event.pointerType === "touch") return;
          // A scrollbar drag or page can end outside this element.
          releasePointer.current?.();
          startReaderInput();
          const pointerId = event.pointerId;
          readerGesture.current = pointerId;
          const release = () => {
            window.removeEventListener("pointerup", end);
            window.removeEventListener("pointercancel", end);
            window.removeEventListener("blur", release);
            if (readerGesture.current === pointerId) readerGesture.current = null;
            releasePointer.current = null;
          };
          const end = (up: PointerEvent) => {
            if (up.pointerId !== pointerId) return;
            release();
            settleReaderInputNextFrame();
          };
          window.addEventListener("pointerup", end);
          window.addEventListener("pointercancel", end);
          window.addEventListener("blur", release);
          releasePointer.current = release;
        }}
        // Keyboard focus moving to an earlier message scrolls it into view.
        onFocus={event => {
          if (event.target === ref.current || readerGesture.current !== null) return;
          startReaderInput();
          settleReaderInputNextFrame();
        }}
        tabIndex={keyboardTranscript || scrollingHistory ? 0 : undefined}
        role={keyboardTranscript || scrollingHistory ? "region" : undefined}
        aria-label={transcriptKind === "task" ? "Task conversation messages" : keyboardTranscript || scrollingHistory ? "Conversation messages" : undefined}
        onClick={keyboardTranscript ? event => {
          const { currentTarget, target } = event;
          if (event.defaultPrevented || event.detail !== 1 || event.button !== 0 ||
            event.altKey || event.ctrlKey || event.metaKey || event.shiftKey ||
            !(target instanceof Element) || !currentTarget.contains(target)) return;
          const control = target.closest(INTERACTIVE_TRANSCRIPT_TARGET);
          if (control && control !== currentTarget) return;
          const selection = currentTarget.ownerDocument.getSelection();
          if (selection && !selection.isCollapsed) return;
          if (currentTarget.ownerDocument.activeElement !== currentTarget) {
            currentTarget.focus({ preventScroll: true });
          }
        } : undefined}
        onKeyDown={event => {
          if (keyboardTranscript && (event.defaultPrevented || event.target !== event.currentTarget)) return;
          if (SCROLL_KEYS.has(event.key) || event.key === " ") {
            pendingHashTarget.current = null;
            if (EARLIER_HISTORY_KEYS.has(event.key) || (event.key === " " && event.shiftKey)) startReaderInput();
            else endReaderInput();
          }
          if (EARLIER_HISTORY_KEYS.has(event.key) && ref.current && ref.current.scrollTop <= 192) requestEarlierHistory();
        }}
        onTouchStart={event => {
          pendingHashTarget.current = null;
          startReaderInput();
          readerGesture.current = "touch";
          touchStartY.current = event.touches.length === 1 ? event.touches[0]!.clientY : null;
        }}
        onTouchMove={event => {
          const start = touchStartY.current;
          if (start !== null && event.touches.length === 1 && event.touches[0]!.clientY > start + 16
            && ref.current && ref.current.scrollTop <= 192) {
            touchStartY.current = null;
            requestEarlierHistory();
          }
        }}
        // Momentum after the finger lifts is still the reader's scroll.
        onTouchEnd={event => {
          touchStartY.current = null;
          if (event.touches.length) return;
          readerGesture.current = null;
          settleReaderInputNextFrame();
        }}
        onTouchCancel={event => {
          if (event.touches.length) return;
          readerGesture.current = null;
          settleReaderInputNextFrame();
        }}
        onWheel={event => {
          pendingHashTarget.current = null;
          upwardIntent.current = event.deltaY < 0;
          if (event.deltaY < 0) startReaderInput();
          else if (event.deltaY > 0) endReaderInput();
          if (event.deltaY < 0 && ref.current && ref.current.scrollTop <= 192) requestEarlierHistory();
        }}
        // Keep the viewport tied to the flex-sized wrapper vertically —
        // percentage heights don't reliably resolve against flex-determined
        // block heights, which let the thread overflow the page. In the
        // streamlined shell, extend only the scroll box through the page's
        // right gutter; matching padding preserves the message column while
        // placing the scrollbar against the properties-panel boundary.
        className={cn(
          "task-chat-scroll-viewport scrollbar-while-scrolling absolute inset-y-0 left-0 overflow-y-auto outline-none focus-visible:outline-none",
          streamlined
            ? "-right-4 overflow-x-hidden pr-4 md:-right-6 md:pr-6"
            : "right-0",
          className,
        )}
        data-testid="task-chat-scroller"
        // Mobile: reading away from the latest message tucks the bottom nav
        // and composer away; heading back toward it brings them back.
        data-mobile-chrome-scroll="bottom"
        data-scroll-active={navigation.initialScrollActive ? "true" : undefined}
      >
        {scrollingHistory ? <>
        {scrollingHistory && (scrollingHistory.hasMore || scrollingHistory.loading || scrollingHistory.error) ? (
          <div role="status" className="flex h-8 items-center justify-center gap-2 text-xs text-muted-foreground" data-testid="chat-history-status">
            {scrollingHistory.error ? <>
              <span>Earlier messages couldn’t load.</span>
              <button type="button" className="underline underline-offset-4" onClick={() => scrollingHistory.load()}>Retry</button>
            </> : scrollingHistory.loading ? "Loading earlier messages…" : "Scroll up for earlier messages"}
          </div>
        ) : null}
        {children}
        </> : children}
      </div>
      {pillPhase !== "hidden" ? (
        <button
          type="button"
          aria-label="Scroll to latest"
          onClick={handleJumpToLatest}
          onAnimationEnd={() => {
            if (pillPhase === "out") setPillPhase("hidden");
          }}
          // The tc-scroll-pill-* keyframes carry the translate(-50%) X-centering
          // (fill: both keeps it after the animation) — no -translate-x-1/2 here.
          className={cn(
            "absolute left-1/2 flex size-8 items-center justify-center rounded-full border border-border bg-background shadow-sm hover:bg-muted",
            streamlined ? "bottom-7" : "bottom-3",
            pillPhase === "out" ? "tc-scroll-pill-out" : "tc-scroll-pill-in",
          )}
        >
          <ArrowDown className="h-4 w-4" />
        </button>
      ) : null}
    </div>
    </TaskChatReaderAwayProvider>
  );
}
