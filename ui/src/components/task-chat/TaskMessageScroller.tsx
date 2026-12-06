import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { invalidateThreadScrollAnchors, readThreadScrollAnchor, threadScrollAnchorDelta, type ThreadScrollAnchor } from "./scroll-anchor";
import { cn } from "@/lib/utils";
import { useStreamlinedTaskChatPresentation } from "./presentation-mode";
import { ArrowDown } from "lucide-react";
import { parseCssTimeMs } from "./motion-tokens";
import { taskChatHashAnchor, useTaskChatScrollNavigation } from "./scroll-navigation";

const PIN_THRESHOLD_PX = 48;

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
  children: ReactNode;
  /** Value that changes whenever content that could grow the thread updates. */
  contentKey: unknown;
  className?: string;
}

/**
 * Scroll container that owns the redesign's auto-follow vs. hold-position rule.
 *
 * Streaming and growth above drawn text follow instantly. A large insertion
 * below a visible sent message first preserves that message, then follows in
 * frame-bounded steps, without a native content glide. Only upward intent
 * beyond the pin tolerance releases follow; downward input and taps keep it.
 *
 * Re-follow is easing-aware: clicking the pill glides down smoothly, and while
 * that glide is in flight (`easingRef`) the scroll handler must not unpin —
 * the smooth scroll fires intermediate scroll events that would otherwise
 * re-show the pill mid-glide (the known stick-to-bottom failure mode). Arrival
 * within the pin threshold re-pins and hides the pill. Upward intent beyond
 * that tolerance cancels the glide; downward input never releases follow.
 * Above-text compensation stays instant, including during bounded steps.
 */
export function TaskMessageScroller({ children, contentKey, className, scrollingHistory }: TaskMessageScrollerProps) {
  const streamlined = useStreamlinedTaskChatPresentation();
  const navigation = useTaskChatScrollNavigation();
  const initialPositionApplied = useRef(false);
  const appliedNavigation = useRef({ key: navigation.key, hash: navigation.hash });
  const pendingHashTarget = useRef(taskChatHashAnchor(navigation.hash ?? ""));
  const ref = useRef<HTMLDivElement>(null);
  const anchorRef = useRef<ThreadScrollAnchor | null>(null);
  const pinnedRef = useRef(true);
  const easingRef = useRef(false);
  const contentStepsRef = useRef<{ frame: number } | null>(null);
  const sentRef = useRef<{ humanKey: string | HTMLElement; element: HTMLElement; top: number; anchor: ThreadScrollAnchor | null } | null>(null);
  // undefined means not measured yet; null means a measured thread with no
  // own input. Its first send must reveal just like every subsequent send.
  const latestSentKeyRef = useRef<string | HTMLElement | null | undefined>(undefined);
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
  const requestEarlierHistory = useCallback(() => {
    upwardIntent.current = false;
    if (!initialPositionApplied.current || !navigation.ready || !scrollingHistory?.hasMore
      || scrollingHistory.loading || scrollingHistory.error || requestingHistory.current) return;
    requestingHistory.current = true;
    const el = ref.current;
    if (el?.clientHeight) {
      const rect = el.getBoundingClientRect();
      pinnedRef.current = false;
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

  const isPinned = useCallback(() => {
    const el = ref.current;
    if (!el) return true;
    return el.scrollHeight - el.scrollTop - el.clientHeight <= PIN_THRESHOLD_PX;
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
      const delta = threadScrollAnchorDelta(el, anchorRef.current, el.getBoundingClientRect().top);
      if (delta) el.scrollTop += delta;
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

  const rememberAnchor = useCallback((capture = true, measureSent = true) => {
    const el = ref.current;
    if (!el || el.clientHeight === 0) return;
    if (pinnedRef.current) {
      anchorRef.current = null;
      // Measure at most the latest sent body and its already-drawn answer,
      // never every historical row on each word. Above-answer reasoning must
      // still be compensated instantly, even while the sent row is visible.
      if (measureSent) {
        const humans = el.querySelectorAll<HTMLElement>('[data-conversation-text="human"]');
        const sent = humans.item(humans.length - 1);
        const viewport = el.getBoundingClientRect();
        const box = sent?.getBoundingClientRect();
        const previous = sentRef.current;
        sentRef.current = null;
        let element: HTMLElement | null = null;
        if (sent && box && box.bottom > viewport.top && box.top < viewport.bottom) {
          const answers = el.querySelectorAll<HTMLElement>('[data-conversation-text="final"]');
          const answer = answers.item(answers.length - 1);
          const answerBox = answer?.getBoundingClientRect();
          const drawnAnswer = answer && answerBox && (sent.compareDocumentPosition(answer) & Node.DOCUMENT_POSITION_FOLLOWING)
            && answerBox.bottom > viewport.top && answerBox.top < viewport.bottom;
          element = drawnAnswer ? answer : sent;
        } else if (contentStepsRef.current && previous && el.contains(previous.element)) {
          // Keep compensating above the drawn answer after the sent body has
          // left the viewport during bounded follow.
          element = previous.element;
        }
        if (sent && element) {
          const top = element.getBoundingClientRect().top - viewport.top;
          const owner = element.closest<HTMLElement>("[data-thread-anchor]");
          const textKind = element.dataset.conversationText;
          const textIndex = owner ? [...owner.querySelectorAll<HTMLElement>("[data-conversation-text]")]
            .filter(body => body.dataset.conversationText === textKind).indexOf(element) : 0;
          // Admission can reparent the own bubble from the pinned tail into
          // history. Match its logical row, not the replaced DOM node.
          const humanKey = sent.closest<HTMLElement>("[data-thread-anchor]")?.dataset.threadAnchor ?? sent;
          sentRef.current = { humanKey, element, top, anchor: owner ? {
            id: owner.dataset.threadAnchor!, top, textKind, textIndex,
          } : null };
        }
      }
    } else if (capture) {
      const rect = el.getBoundingClientRect();
      anchorRef.current = readThreadScrollAnchor(el, rect.top, rect.bottom);
    }
    if (initialPositionApplied.current) navigation.remember(el.scrollTop, anchorRef.current, pinnedRef.current);
  }, [navigation.key, navigation.hash, navigation.ready]);

  const stopContentSteps = useCallback(() => {
    if (contentStepsRef.current) cancelAnimationFrame(contentStepsRef.current.frame);
    contentStepsRef.current = null;
  }, []);

  const startContentSteps = useCallback(() => {
    const el = ref.current;
    if (!el) return;
    if (contentStepsRef.current) return;
    const step = () => {
      const follow = contentStepsRef.current;
      const el = ref.current;
      if (!follow || !el) return;
      const gap = Math.max(0, el.scrollHeight - el.clientHeight - el.scrollTop);
      if (document.visibilityState === "hidden") {
        stopContentSteps();
        scrollToBottom();
      } else {
        // Exactly one write per animation frame. Newly arrived chunks only
        // extend scrollHeight, never add a second write or accelerate timers.
        el.scrollTop += Math.min(PIN_THRESHOLD_PX, gap);
        if (gap <= PIN_THRESHOLD_PX) stopContentSteps();
        else follow.frame = requestAnimationFrame(step);
      }
      previousScrollTop.current = el.scrollTop;
      rememberAnchor(false);
    };
    contentStepsRef.current = { frame: requestAnimationFrame(step) };
  }, [rememberAnchor, scrollToBottom, stopContentSteps]);

  const releaseFollow = useCallback(() => {
    const el = ref.current;
    if (!el) return;
    stopContentSteps();
    // Stop the explicitly requested latest glide too, before native keyboard
    // or scrollbar input. A body tap alone is not scrolling intent.
    if (easingRef.current) el.scrollTop = el.scrollTop;
    easingRef.current = false;
    pinnedRef.current = false;
    rememberAnchor();
    showPill();
  }, [rememberAnchor, showPill, stopContentSteps]);

  const reconcileContent = useCallback(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    if (!el || el.clientHeight === 0) return;
    invalidateThreadScrollAnchors(el);
    const humans = el.querySelectorAll<HTMLElement>('[data-conversation-text="human"]');
    const latestHuman = humans.item(humans.length - 1);
    const latestKey = latestHuman?.closest<HTMLElement>("[data-thread-anchor]")?.dataset.threadAnchor ?? latestHuman;
    const newSent = latestSentKeyRef.current !== undefined && latestKey != null && latestKey !== latestSentKeyRef.current;
    // A temporarily absent body must not turn its later hydration into a send.
    if (latestKey != null || latestSentKeyRef.current === undefined) latestSentKeyRef.current = latestKey;
    // Sending is an explicit latest intent, not answer growth. Reveal the new
    // own body in this layout commit, even while reading or stepping.
    if (newSent) {
      stopContentSteps();
      easingRef.current = false;
      pinnedRef.current = true;
      upwardIntent.current = false;
      scrollToBottom();
      hidePill();
    }
    // Clicking latest is an explicit follow intent. If content or the composer
    // changes during its glide, finish at the new bottom instead of restoring
    // the old reading anchor and cancelling the browser's smooth scroll.
    if (easingRef.current) {
      easingRef.current = false;
      pinnedRef.current = true;
      hidePill();
    }
    if (pinnedRef.current) {
      const growth = el.scrollHeight - previousScrollHeight.current;
      const sent = sentRef.current;
      const sentShift = sent && latestKey === sent.humanKey
        ? el.contains(sent.element)
          ? sent.element.getBoundingClientRect().top - el.getBoundingClientRect().top - sent.top
          : threadScrollAnchorDelta(el, sent.anchor, el.getBoundingClientRect().top)
        : contentStepsRef.current ? 0 : growth;
      if (document.visibilityState === "hidden") {
        stopContentSteps();
        scrollToBottom();
      } else if (contentStepsRef.current) {
        // Only movement ABOVE the drawn body needs instant compensation.
        // Growth below it extends the target of the existing frame chain.
        if (sentShift) el.scrollTop += sentShift;
      } else if (!newSent && previousScrollHeight.current > 0 && growth - sentShift > PIN_THRESHOLD_PX) {
        el.scrollTop += sentShift;
        // Reduced motion must not change follow intent. These are discrete,
        // bounded scroll positions in either mode, never a smooth glide.
        startContentSteps();
      } else scrollToBottom();
    } else {
      const delta = threadScrollAnchorDelta(el, anchorRef.current, el.getBoundingClientRect().top);
      if (delta) el.scrollTop += delta;
    }
    // Compensation preserves the existing reading anchor. Recapture only when
    // the reader scrolls or navigation selects a different position.
    rememberAnchor(false);
    previousScrollTop.current = el.scrollTop;
    previousScrollHeight.current = el.scrollHeight;
  }, [rememberAnchor, scrollToBottom, hidePill, startContentSteps, stopContentSteps, navigation.ready]);

  const handleScroll = useCallback(() => {
    if (!navigation.ready || !ref.current?.clientHeight) return;
    const top = ref.current.scrollTop;
    const moved = top !== previousScrollTop.current;
    const scrollingUp = top < previousScrollTop.current;
    if (sentRef.current) {
      const movement = top - previousScrollTop.current;
      sentRef.current.top -= movement;
      if (sentRef.current.anchor) sentRef.current.anchor.top -= movement;
    }
    previousScrollTop.current = top;
    if (previousScrollHeight.current > 0 && pinnedRef.current && !scrollingUp && !upwardIntent.current &&
      ref.current.scrollHeight > previousScrollHeight.current) {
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
      rememberAnchor(false, false);
      if (pinnedRef.current) hidePill();
      return;
    }
    if (contentStepsRef.current) {
      // Native downward keys/swipes can advance or finish the follow; they
      // cannot release it. Our writes record their position before this event.
      if (scrollingUp && !isPinned()) releaseFollow();
      else if (moved && isPinned()) {
        stopContentSteps();
        scrollToBottom();
        previousScrollTop.current = ref.current.scrollTop;
      }
      rememberAnchor(false, false);
      return;
    }
    const pinned = !requestingHistory.current && isPinned();
    if (easingRef.current) {
      // Smooth re-follow in flight: intermediate scroll events must not
      // unpin/re-show the pill. Only act once we arrive within the threshold.
      if (pinned) {
        easingRef.current = false;
        pinnedRef.current = true;
        hidePill();
      }
      rememberAnchor(moved, false);
      return;
    }
    pinnedRef.current = pinned;
    if (pinned) upwardIntent.current = false;
    rememberAnchor(moved, false);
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
    releaseFollow,
    stopContentSteps,
    scrollToBottom,
    navigation.ready,
  ]);

  const handleJumpToLatest = useCallback(() => {
    pendingHashTarget.current = null;
    upwardIntent.current = false;
    stopContentSteps();
    const el = ref.current;
    if (!el) return;
    if (isPinned()) {
      // Already at (or within threshold of) the bottom: no glide needed.
      pinnedRef.current = true;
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
      pinnedRef.current = true;
      hidePill();
    }
  }, [isPinned, hidePill, stopContentSteps]);

  useEffect(() => {
    const settleHidden = () => {
      if (document.visibilityState !== "hidden" || (!contentStepsRef.current && !easingRef.current)) return;
      stopContentSteps();
      easingRef.current = false;
      pinnedRef.current = true;
      scrollToBottom();
      previousScrollTop.current = ref.current?.scrollTop ?? 0;
      rememberAnchor(false);
      hidePill();
    };
    document.addEventListener("visibilitychange", settleHidden);
    return () => {
      document.removeEventListener("visibilitychange", settleHidden);
      stopContentSteps();
    };
  }, [hidePill, rememberAnchor, scrollToBottom, stopContentSteps]);

  useEffect(() => () => {
    if (scrollbarIdleTimerRef.current !== null) {
      window.clearTimeout(scrollbarIdleTimerRef.current);
    }
  }, []);

  useLayoutEffect(() => {
    const el = ref.current;
    if (!el || typeof MutationObserver === "undefined") return;
    // A nested renderer/portal can replace a body without changing contentKey
    // or total height. Invalidate identities then, not on every scroll event.
    // Scrollbar activity and word/attribute styling do not invalidate this index.
    const observer = new MutationObserver(() => invalidateThreadScrollAnchors(el));
    observer.observe(el, { childList: true, subtree: true, attributes: true,
      attributeFilter: ["data-thread-anchor", "data-conversation-text"] });
    return () => {
      observer.disconnect();
      invalidateThreadScrollAnchors(el);
    };
  }, []);

  useLayoutEffect(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    if (!el) return;
    clientHeightRef.current = el.clientHeight;
    clientWidthRef.current = el.clientWidth;
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(() => {
      if (followViewportResize() && pinnedRef.current) hidePill();
      reconcileContent();
    });
    observer.observe(el);
    // The viewport itself does not resize when an image or historical row
    // grows. Observe the content box too, before the browser paints it.
    for (const child of el.children) observer.observe(child);
    return () => observer.disconnect();
  }, [followViewportResize, hidePill, reconcileContent, navigation.ready]);

  // Follow new content only when already pinned; otherwise hold position.
  // History status can insert or remove a row without changing contentKey.
  // Reconcile that layout in this commit, before the browser paints it.
  useLayoutEffect(() => {
    if (!navigation.ready) return;
    const el = ref.current;
    if (el) invalidateThreadScrollAnchors(el);
    if (appliedNavigation.current.key !== navigation.key || appliedNavigation.current.hash !== navigation.hash) {
      appliedNavigation.current = { key: navigation.key, hash: navigation.hash };
      initialPositionApplied.current = false;
      stopContentSteps();
      easingRef.current = false;
      sentRef.current = null;
      latestSentKeyRef.current = undefined;
      previousScrollHeight.current = 0;
      pendingHashTarget.current = taskChatHashAnchor(navigation.hash ?? "");
    }
    const target = pendingHashTarget.current ? document.getElementById(pendingHashTarget.current) : null;
    if (el && el.clientHeight > 0 && navigation.ready &&
      (!initialPositionApplied.current || (target && el.contains(target)))) {
      const top = navigation.initialPosition(el, el.getBoundingClientRect().top, el.scrollTop, { restore: !initialPositionApplied.current });
      if (top !== null) {
        el.scrollTop = top;
        pinnedRef.current = isPinned();
        rememberAnchor();
        pendingHashTarget.current = null;
      }
      initialPositionApplied.current = true;
    }
    reconcileContent();
  }, [contentKey, scrollingHistory?.hasMore, scrollingHistory?.loading, scrollingHistory?.error,
    reconcileContent, navigation.key, navigation.hash, navigation.ready]);

  return (
    <div className="relative min-h-0 flex-1">
      <div
        ref={ref}
        onScroll={handleScroll}
        onPointerDown={() => {
          pendingHashTarget.current = null;
          // A tap (including on the scrollbar track) is not upward intent.
          // The resulting native scroll event decides direction and distance.
        }}
        tabIndex={scrollingHistory ? 0 : undefined}
        role={scrollingHistory ? "region" : undefined}
        aria-label={scrollingHistory ? "Conversation messages" : undefined}
        onKeyDown={event => {
          if (event.target instanceof HTMLElement && event.target.closest('input, textarea, [contenteditable="true"]')) return;
          if (["ArrowUp", "ArrowDown", "PageUp", "PageDown", "Home", "End", " "].includes(event.key)) {
            pendingHashTarget.current = null;
            upwardIntent.current = ["ArrowUp", "PageUp", "Home"].includes(event.key) || (event.key === " " && event.shiftKey);
          }
          if (["ArrowUp", "PageUp", "Home"].includes(event.key) && ref.current && ref.current.scrollTop <= 192) requestEarlierHistory();
        }}
        onTouchStart={event => { pendingHashTarget.current = null; touchStartY.current = event.touches.length === 1 ? event.touches[0]!.clientY : null; }}
        onTouchMove={event => {
          const start = touchStartY.current;
          if (start !== null && event.touches.length === 1) {
            const distance = event.touches[0]!.clientY - start;
            upwardIntent.current = distance > 0;
            const el = ref.current;
            if (distance > 16 && el && el.scrollTop > 0 &&
              el.scrollHeight - el.clientHeight - el.scrollTop + distance > PIN_THRESHOLD_PX) releaseFollow();
          }
          if (start !== null && event.touches.length === 1 && event.touches[0]!.clientY > start + 16
            && ref.current && ref.current.scrollTop <= 192) {
            touchStartY.current = null;
            requestEarlierHistory();
          }
        }}
        onTouchEnd={() => { touchStartY.current = null; }}
        onWheel={event => {
          pendingHashTarget.current = null;
          upwardIntent.current = event.deltaY < 0;
          const el = ref.current;
          // Preserve the existing directionless-wheel cancellation of an
          // explicit glide from a HELD reading position. This does not release
          // pinned follow (or content steps), and downward wheels keep gliding.
          if (event.deltaY === 0 && easingRef.current && !pinnedRef.current && el) {
            el.scrollTop = el.scrollTop;
            easingRef.current = false;
          }
          if (event.deltaY < 0 && el && el.scrollTop > 0 &&
            el.scrollHeight - el.clientHeight - el.scrollTop - event.deltaY > PIN_THRESHOLD_PX) releaseFollow();
          if (event.deltaY < 0 && ref.current && ref.current.scrollTop <= 192) requestEarlierHistory();
        }}
        // Keep the viewport tied to the flex-sized wrapper vertically —
        // percentage heights don't reliably resolve against flex-determined
        // block heights, which let the thread overflow the page. In the
        // streamlined shell, extend only the scroll box through the page's
        // right gutter; matching padding preserves the message column while
        // placing the scrollbar against the properties-panel boundary.
        className={cn(
          "task-chat-scroll-viewport scrollbar-while-scrolling absolute inset-y-0 left-0 overflow-y-auto",
          streamlined
            ? "-right-4 overflow-x-hidden pr-4 md:-right-6 md:pr-6"
            : "right-0",
          className,
        )}
        data-testid="task-chat-scroller"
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
          // Pointer activation must not move focus out of the composer.
          // Keyboard activation retains the button's normal tab semantics.
          onPointerDown={event => event.preventDefault()}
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
  );
}
