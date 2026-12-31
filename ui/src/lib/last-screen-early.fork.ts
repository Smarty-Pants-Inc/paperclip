import {
  BOX_LOOK, confirmChat, confirmsDrawing, endsYes, lastScreenKey, readLastScreen, removeLastScreen, sameChatFacts, signInMark, sweepLastScreens, TEXT_LOOK, windowTheme,
  type Confirmation, type LastScreen, type Rect,
} from "./last-screen-record.fork";
import { coordinatorRelativeLabel } from "./relative-label.fork";

/**
 * Ours. Runs in the page's head before the app is loaded, and before any of the chat is read. On a chat's address it asks
 * the server for the six facts. If that chat has a saved last screen, the text is drawn only on a full match
 * (`last-screen-record.fork.ts`). The app then puts the picture in its own place while it loads and takes it away in the
 * frame that shows the chat (`last-screen.fork.ts`). With the same answer the app later saves the chat's next last screen.
 */
export interface EarlyLastScreen {
  key: string;
  /** The browser's state when the page began (`signInMark`). */
  mark: string;
  first: Promise<Confirmation | null>;
  /** While the text stands there. */
  standing?: { picture: HTMLElement; screen: LastScreen };
  /** Called when the text is drawn: the app may be waiting for it already. */
  drawn?: () => void;
  /** Takes the picture away, and keeps a late answer from drawing one. */
  drop: () => void;
}

const LONGEST_MS = 30_000;
/** While it is there, `index.css` hides the app's own loading pages: they would stick out beside the text. */
const STANDS = "data-last-screen";

const px = (value: number) => `${value}px`;

function place([left, top, width, height]: Rect, parent: Element, element = document.createElement("div")) {
  Object.assign(element.style, { position: "absolute", left: px(left), top: px(top), width: px(width), height: px(height) });
  return parent.appendChild(element);
}

/** Saved text goes in as text, and saved looks only as the values of the properties named in the record's file. */
function draw(screen: LastScreen): HTMLElement {
  const { thread, floor, lines, boxes, frames, looks } = screen;
  // The message box stands at the bottom of the window, and so does what hangs from it.
  const taller = innerHeight - screen.window[1];
  const picture = document.createElement("div");
  picture.id = "last-screen";
  picture.className = "ph-mask ph-sensitive"; // `ANALYTICS_MASK_CLASS`, whose module is too large for the head.
  picture.inert = true;
  Object.assign(picture.style, {
    position: "fixed", zIndex: "10", left: px(thread[0]), top: px(thread[1]), width: px(thread[2]), height: px(thread[3] + taller),
  });
  place([0, 0, thread[2], floor + taller], picture).style.backgroundColor = screen.ground;
  const places = frames.map(([left, top, width, height, hangs], i) => {
    const down = hangs ? taller : 0;
    // The first is the messages' own place: it grows with the window, the others only move.
    const element = place(i ? [left, top + down, width, height] : [left, top, width, Math.max(0, height + taller)], picture);
    element.style.overflow = "hidden";
    return { element, left, top: i ? top : top - down };
  });
  const put = (item: { in: number; at: Rect }, made?: HTMLDivElement) => {
    const { element, left, top } = places[item.in];
    return place([item.at[0] - left, item.at[1] - top, item.at[2], item.at[3]], element, made);
  };
  for (const box of boxes) {
    const { style } = put(box);
    style.boxSizing = "border-box";
    BOX_LOOK.forEach((name, i) => { style[name] = box.look[i]; });
  }
  // Many lines share few looks.
  const plain = looks.map(look => {
    const element = document.createElement("div");
    TEXT_LOOK.forEach((name, i) => { element.style[name] = look[i] || looks[0][i]; });
    element.style.whiteSpace = "pre";
    return element;
  });
  for (const line of lines) {
    const element = put(line, plain[line.look].cloneNode() as HTMLDivElement);
    const { style } = element;
    style.lineHeight = px(line.at[3]);
    if (line.dots) Object.assign(style, { overflow: "hidden", textOverflow: "ellipsis" });
    if (line.mark) {
      Object.assign(style, { display: "list-item", listStyleType: line.mark[0], listStylePosition: "outside" });
      style.setProperty("counter-set", `list-item ${line.mark[1]}`);
      continue;
    }
    const time = line.time && coordinatorRelativeLabel(line.time, Date.now());
    element.textContent = time || line.text;
    // A time under a person's own message ends at the bubble's edge, whatever it says now.
    if (time && line.at[0] + line.at[2] / 2 > thread[2] / 2) {
      Object.assign(style, { width: "max-content", left: "auto", right: px(frames[line.in][0] + frames[line.in][2] - line.at[0] - line.at[2]) });
    }
  }
  return picture;
}

function whenBody(then: () => void) {
  if (document.body) return then();
  const observer = new MutationObserver(() => {
    if (!document.body) return;
    observer.disconnect();
    then();
  });
  observer.observe(document.documentElement, { childList: true });
}

// Expiry belongs to the document, not the app or the picture. Keep looking even on the startup error page.
function watchLastScreens() {
  sweepLastScreens();
  let sweptAt = Date.now();
  const sweep = () => {
    sweptAt = Date.now();
    sweepLastScreens();
  };
  // By the time of day, looked at often: a computer that wakes with this tab in view tells the page nothing.
  setInterval(() => { if (Math.abs(Date.now() - sweptAt) > 5 * 60_000) sweep(); }, 10_000);
  document.addEventListener("visibilitychange", () => { if (document.visibilityState === "visible") sweep(); });
  document.addEventListener("resume", sweep);
  for (const back of ["pageshow", "focus"]) window.addEventListener(back, sweep);
  // What this tab wrote before it could hear of a refusal or a sign-out in another one goes now.
  window.addEventListener("storage", event => { if (endsYes(event)) sweep(); });
}

watchLastScreens();
const key = window === window.top ? lastScreenKey(location.pathname) : null;
if (key) {
  // An address that names a place in the chat opens there, not at the newest message.
  const saved = location.hash ? null : readLastScreen(key);
  const mark = signInMark();
  const over = new AbortController();
  const { signal } = over;
  let ground: HTMLElement | undefined;
  const early: EarlyLastScreen = {
    key, mark, first: confirmChat(location.pathname),
    drop() {
      over.abort();
      document.documentElement.removeAttribute(STANDS);
      ground?.remove();
      early.standing?.picture.remove();
      delete early.standing;
    },
  };
  (window as { __PAPERCLIP_LAST_SCREEN__?: EarlyLastScreen }).__PAPERCLIP_LAST_SCREEN__ = early;
  if (saved) {
    const { raw, screen } = saved;
    // Another tab signed out, let another person in or found the chat closed: the text goes at once.
    addEventListener("storage", () => { if (signInMark() !== mark || !readLastScreen(key)) early.drop(); }, { signal });
    addEventListener("resize", () => { if (innerWidth !== screen.window[0]) early.drop(); }, { signal });
    // Never in a page that nobody looks at, nor in the one the browser keeps for Back.
    addEventListener("pagehide", early.drop, { signal });
    document.addEventListener("visibilitychange", () => { if (document.visibilityState !== "visible") early.drop(); }, { signal });
    void early.first.then(yes => whenBody(() => {
      try {
        // Now, not when the answer came: the record may have grown old, or have been deleted or replaced.
        sweepLastScreens();
        const same = readLastScreen(key)?.raw === raw;
        if (!yes || !same) return early.drop();
        // The stylesheet can hold up the body long after the answer. The deadline runs to this draw.
        if (!confirmsDrawing(yes) || !sameChatFacts(yes.facts, screen.facts) || screen.window[0] !== innerWidth || screen.window[2] !== windowTheme()) {
          return removeLastScreen(key);
        }
        if (signal.aborted || document.visibilityState !== "visible") return early.drop();
        // The whole window has the thread's colour, behind everything, until the app has drawn its own.
        ground = document.body.appendChild(document.createElement("div"));
        Object.assign(ground.style, { position: "fixed", inset: "0", zIndex: "-1", backgroundColor: screen.ground });
        early.standing = { screen, picture: document.body.appendChild(draw(screen)) };
        document.documentElement.setAttribute(STANDS, "");
        early.drawn?.();
        // An app that shows neither this chat nor anything else by then has failed. By the time of day: a computer may sleep meanwhile.
        const drawnAt = Date.now();
        const look = setInterval(() => { if (Math.abs(Date.now() - drawnAt) > LONGEST_MS) early.drop(); }, 1_000);
        signal.addEventListener("abort", () => clearInterval(look));
      } catch {
        early.drop();
        removeLastScreen(key);
      }
    }));
  }
}
