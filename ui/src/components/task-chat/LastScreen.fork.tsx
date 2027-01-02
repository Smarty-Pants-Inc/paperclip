import { createContext, useContext, useEffect, useLayoutEffect, useMemo, useRef, type RefObject } from "react";
import { useLocation } from "@/lib/router";
import { endsYes, LINE_IS_BACK } from "@/lib/last-screen-record.fork";
import { adoptLastScreen, dropLastScreenElsewhere, lastScreenKeeper, takeOverLastScreen } from "@/lib/last-screen.fork";

/** A still thread has not changed for this long. */
const STILL_MS = 1_000;

/** Where the chat's saved last screen stands until the thread is shown. Always there, so that nothing in the page changes for it. */
export function LastScreenPlace({ conversationId }: { conversationId: string | null }) {
  const ref = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => { if (ref.current) adoptLastScreen(ref.current, conversationId); }, [conversationId]);
  return <div ref={ref} className="contents" data-testid="task-chat-last-screen" />;
}

/** Any other address takes the picture away. */
export function LastScreenAddress() {
  const { pathname } = useLocation();
  useLayoutEffect(() => dropLastScreenElsewhere(pathname), [pathname]);
  return null;
}

/** The chat's agent as an address can name it: its id and its name, with a space between. A text stays the same from draw to draw. */
export const LastScreenAgent = createContext("");

/** Saves an agent chat's last screen: when the thread has come to rest, and when the page is left or hidden. */
export function useLastScreen({ thread, conversationId, revealed, whole, changed, copyCard }: {
  thread: RefObject<HTMLElement | null>;
  /** Null: not an agent chat, or none yet. */
  conversationId: string | null;
  revealed: boolean;
  /** Everything the first frame waits for is in. */
  whole: boolean;
  changed: unknown;
  /** An open card's words may be saved: it is a plain question. */
  copyCard: boolean;
}) {
  const { pathname } = useLocation();
  const agent = useContext(LastScreenAgent);
  const same = useRef(false);
  const save = useRef(() => {});
  const keeper = useMemo(() => conversationId && agent ? lastScreenKeeper(pathname, conversationId, agent.split(" "), () => save.current()) : null, [pathname, conversationId, agent]);
  save.current = () => {
    if (keeper && revealed && whole && thread.current) same.current = keeper.save(thread.current, copyCard, same.current);
  };
  useLayoutEffect(() => revealed ? takeOverLastScreen(thread.current, conversationId) : undefined, [revealed, thread, conversationId]);
  // The server's word when the chat is there. A reply that keeps growing must not put that off.
  useEffect(() => {
    if (!keeper || !revealed) return;
    const timer = setTimeout(keeper.confirm, STILL_MS);
    return () => clearTimeout(timer);
  }, [keeper, revealed]);
  useEffect(() => {
    same.current = false;
    if (!keeper || !revealed || !whole) return;
    const timer = setTimeout(keeper.confirm, STILL_MS);
    return () => clearTimeout(timer);
  }, [keeper, revealed, whole, changed, copyCard]);
  // It came to rest further up. Once the person, or the page itself, has scrolled to its end, it is saved.
  useEffect(() => {
    const element = thread.current;
    if (!keeper || !revealed || !element) return;
    let timer: ReturnType<typeof setTimeout>;
    const scrolled = () => {
      if (same.current) return;
      clearTimeout(timer);
      timer = setTimeout(keeper.confirm, STILL_MS);
    };
    // Something was chosen in an open card, or another of its questions was opened. The thread itself is told of neither.
    const pressed = ({ target }: Event) => {
      if (!(target as Element).closest("[data-testid=task-chat-composer-takeover]")) return;
      clearTimeout(timer);
      timer = setTimeout(() => {
        same.current = false;
        keeper.confirm();
      }, STILL_MS);
    };
    // Confirmation or Stop can change whether a bubble may be copied without changing the text or its length.
    const delivery = new MutationObserver(() => {
      same.current = false;
      scrolled();
    });
    delivery.observe(element, { subtree: true, attributes: true, attributeFilter: ["data-last-screen-omit"] });
    const over = new AbortController();
    const { signal } = over;
    element.addEventListener("scroll", scrolled, { capture: true, passive: true, signal });
    for (const press of ["click", "keyup"]) element.addEventListener(press, pressed, { signal });
    return () => {
      clearTimeout(timer);
      delivery.disconnect();
      over.abort();
    };
  }, [keeper, revealed, thread]);
  useEffect(() => {
    if (!keeper) return;
    const hide = () => {
      if (document.hidden) save.current();
      else if (same.current) keeper.confirm();
    };
    // A page that comes back by Back gets "resume" first in some browsers, and "pageshow" in all.
    let left = false;
    const back = ({ type }: Event) => {
      if (left !== (type === "pageshow")) return;
      left = false;
      keeper.again();
    };
    const over = new AbortController();
    const { signal } = over;
    document.addEventListener("visibilitychange", hide, { signal });
    document.addEventListener("resume", back, { signal });
    window.addEventListener("pageshow", back, { signal });
    window.addEventListener("storage", event => { if (endsYes(event)) keeper.refused(); }, { signal });
    window.addEventListener(LINE_IS_BACK, () => { if (!keeper.isAsking()) keeper.again(); }, { signal });
    window.addEventListener("pagehide", () => {
      left = true;
      save.current();
    }, { signal });
    window.addEventListener("resize", () => { same.current = false; }, { signal });
    return () => {
      over.abort();
      keeper.stop();
    };
  }, [keeper]);
}
