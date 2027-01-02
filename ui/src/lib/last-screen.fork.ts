import { browserBuildCommit } from "./build-commit";
import {
  BOX_LOOK, browserDataOwner, confirmChat, confirmsSaving, endLastScreens, lastScreenKey, lastScreenOpening, recheckQuestions, removeLastScreen, sameChatFacts, signInMark, TEXT_LOOK, windowTheme, writeLastScreen,
  type Confirmation, type LastScreen, type Rect,
} from "./last-screen-record.fork";

/** Takes the early picture away for good: the chat itself is shown, or something else is. */
export const dropLastScreen = () => lastScreenOpening()?.drop();

/** The page shows another address than the one the picture was drawn for, or a question was asked for. */
export function dropLastScreenElsewhere(pathname: string) {
  if (lastScreenOpening()?.key !== lastScreenKey(pathname)) dropLastScreen();
  recheckQuestions();
}

/** The picture, if it is this very chat's. The app has read the chat itself by now, and its word counts. */
function standing(conversationId: string | null) {
  const now = lastScreenOpening()?.standing;
  if (!now || !conversationId || now.screen.facts.conversationId === conversationId) return now;
  dropLastScreen();
}

/** Another width than on the last visit, for example with a panel open: the lines break elsewhere. */
const otherWidth = (thread: Element, screen: LastScreen) => Math.abs(thread.getBoundingClientRect().width - screen.thread[2]) > 0.5;

/**
 * The thread is there, still empty: from now on the picture stands in it, below the page's menus, dialogs and messages.
 * It has a shadow tree of its own there. The app's style sheet has many `:has()` rules, and an element put into the page or
 * taken out makes the browser work out the style of all of it again; a shadow tree is out of their reach. Sizes are read in
 * the frame that follows, before it is drawn, when the browser works out the page anyway.
 */
export function adoptLastScreen(place: HTMLElement, conversationId: string | null) {
  const opening = lastScreenOpening();
  if (!opening) return;
  // The server's yes may also come after this.
  opening.drawn = () => {
    const now = standing(conversationId);
    const thread = place.closest("[data-testid=task-chat-thread]");
    if (!now || !thread) return;
    (place.shadowRoot ?? place.attachShadow({ mode: "open" })).append(now.picture);
    requestAnimationFrame(() => { if (place.isConnected && otherWidth(thread, now.screen)) dropLastScreen(); });
  };
  opening.drawn();
}

const HOLD_MS = 1_500;

/**
 * The thread is shown in the next frame, with its card and its message box. Rows that it fills in a moment later (a failed
 * turn, a receipt) would push the messages away and back. So the picture stays over the messages, and over nothing else,
 * until every row stands where it stood: mostly one frame. It goes at once for anything new and for the person's first move.
 */
export function takeOverLastScreen(thread: HTMLElement | null, conversationId: string | null): (() => void) | undefined {
  const { picture, screen } = standing(conversationId) ?? {};
  if (!picture || !screen || !thread) {
    // Also keeps an answer that is still on its way from drawing over the chat.
    dropLastScreen();
    return;
  }
  const messages = picture.children[1] as HTMLElement;
  const near = (a: number, b: number) => Math.abs(a - b) < 1;
  let known: Map<string, { top: number; height: number }> | undefined;
  /** Undefined: something is new. */
  const stands = (stood: NonNullable<typeof known>) => {
    if (!near(messages.getBoundingClientRect().bottom, thread.querySelector(DOCK)?.getBoundingClientRect().top ?? 0)) return;
    const rows = threadRows(thread);
    // A message that isn't there any more was taken back.
    if ([...stood.keys()].some(name => name.startsWith("comment-") && !rows.some(row => rowName(row) === name))) return;
    const last = rows.slice(Math.max(0, rows.findIndex(row => stood.has(rowName(row)))));
    if (last.some(row => !stood.has(rowName(row)))) return;
    return last.length === stood.size && last.every(row => {
      const { top, height } = row.getBoundingClientRect();
      const then = stood.get(rowName(row))!;
      return near(top, then.top) && near(height, then.height);
    });
  };
  const end = performance.now() + HOLD_MS;
  const over = new AbortController();
  const done = () => {
    over.abort();
    dropLastScreen();
  };
  const look = () => {
    if (over.signal.aborted) return;
    // All of this in the frame itself: see `checkLastScreen`. The window's height is such a reading too.
    if (!known) {
      if (otherWidth(thread, screen)) return done();
      const down = screen.thread[1] + (screen.frames[0][4] ? innerHeight - screen.window[1] : 0);
      known = new Map(screen.rows.map(([id, top, height]) => [id, { top: top + down, height }]));
      // What stood in the picture doesn't fade or slide in a second time.
      for (const animation of thread.getAnimations({ subtree: true })) {
        if (Number.isFinite(Number(animation.effect?.getComputedTiming().endTime))) animation.finish();
      }
      // Only now: until this frame the card's place would show the card's first, invisible moment.
      messages.style.backgroundColor = screen.ground;
      picture.replaceChildren(messages);
    }
    if (stands(known) === false && performance.now() < end) requestAnimationFrame(look);
    else done();
  };
  requestAnimationFrame(look);
  for (const move of ["wheel", "touchstart", "pointerdown", "keydown"]) thread.addEventListener(move, done, { signal: over.signal, capture: true, passive: true });
  return done;
}

const DOCK = "[data-testid=task-chat-composer-dock]";
const threadRows = (thread: HTMLElement) => [...thread.querySelectorAll<HTMLElement>("[data-testid=task-chat-scroller] [data-thread-anchor]")]
  .filter(row => !row.parentElement!.closest("[data-thread-anchor]"));
/** A message that was sent in this tab keeps a temporary anchor until the next opening. Its id is the lasting name. */
const rowName = (row: HTMLElement) => row.id || row.dataset.threadAnchor!;

/** Only these are copied: what a person or an agent said, by name, and what stands around it. What is not listed keeps its place, empty. */
const COPIED = ["human-bubble", "agent-bubble", "phase-interstitial", "live-text", "agent-identity", "unanswered-question", "turn-summary", "answer-footer", "created-task"]
  .map(name => `[data-testid=task-chat-${name}]`).concat("[data-thread-item-kind=marker] > [role=separator]", "time").join();
/** Never copied, wherever it stands: what a person typed or chose, an agent's reasoning, the details that open under a reply, other sites' content, and what isn't text. */
const NEVER = `input,textarea,select,iframe,object,embed,svg,img,video,audio,canvas,[contenteditable],[role=textbox],[data-testid=task-chat-bubble-actions],
  [data-last-screen-omit],
  [data-testid=task-chat-answer-details],[data-conversation-text=reasoning],[data-testid^=task-chat-reasoning],[data-testid^=task-chat-thinking]`;

const CLEAR = /[,/] 0\)$/;
/** The first of `TEXT_LOOK`. */
const UNDERLINE = TEXT_LOOK.slice(0, 3);

/** The visible lines of a text node. A single paragraph can extend hundreds of lines above the screen. */
function* textLines(node: Text, bounds: DOMRect, place: { top: number; bottom: number }): Generator<[text: string, rect: DOMRect]> {
  const range = document.createRange();
  const measure = (start: number, end: number) => {
    range.setStart(node, start);
    range.setEnd(node, end);
    return range.getClientRects();
  };
  // Find the two cuts with single-character probes. Never measure the whole remaining paragraph for each hidden line.
  // Include a partially visible line, and leave the exact clipping to the caller.
  const cut = (before: (rect: DOMRect) => boolean, fallback: number) => {
    let low = 0, high = node.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      const rect = measure(mid, mid + 1)[0];
      if (!rect) return fallback; // A collapsed space may have no box.
      if (before(rect)) low = mid + 1;
      else high = mid;
    }
    return low;
  };
  let start = bounds.top < place.top ? cut(rect => rect.bottom <= place.top, 0) : 0;
  const limit = bounds.bottom > place.bottom ? cut(rect => rect.top < place.bottom, node.length) : node.length;
  const rects = (from: number, to: number) => [...measure(from, to)].filter(rect => rect.width > 0);
  const lineOf = (rect: DOMRect) => (rect.top + rect.bottom) / 2;
  while (start < limit) {
    const rest = rects(start, limit);
    if (!rest.length) return;
    const line = lineOf(rest[0]);
    const sameLine = (rect: DOMRect) => Math.abs(lineOf(rect) - line) < rest[0].height / 2;
    let end = limit;
    if (!rest.every(sameLine)) {
      // The last character that still stands on this line.
      let low = start + 1;
      while (low < end) {
        const middle = (low + end + 1) >> 1;
        if (rects(start, middle).every(sameLine)) low = middle;
        else end = middle - 1;
      }
      end = low;
    }
    // Spaces that take no room at the start of a line are not drawn.
    while (start < end && /\s/.test(node.data[start]) && !rects(start, start + 1).length) start++;
    const [first] = rects(start, end);
    if (first) yield [node.data.slice(start, end), first];
    start = end;
  }
}

/** An open card's words may be copied: it says itself that nothing in it is typed or chosen yet. */
function isUntouched(thread: HTMLElement) {
  const forms = [...thread.querySelectorAll<HTMLElement>(`${DOCK} [data-question-touched]`)];
  return forms.length > 0 && forms.every(form => form.dataset.questionTouched === "false");
}

type Copied = Omit<LastScreen, "facts" | "names">;
/** The thread as it stands, as plain data: with an open card's words, if they may be copied, and without. Null while it doesn't stand at its newest message. */
function copyThread(thread: HTMLElement, copyCard: boolean): { whole: Copied; bare: Copied } | null {
  const scroller = thread.querySelector<HTMLElement>("[data-testid=task-chat-scroller]");
  const dock = thread.querySelector<HTMLElement>(DOCK);
  if (!scroller || !dock || scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight > 1) return null;
  const origin = thread.getBoundingClientRect();
  if (origin.width < 1 || !thread.checkVisibility({ visibilityProperty: true })) return null;
  const card = dock.querySelector<HTMLElement>("[data-testid=task-chat-composer-takeover]");
  const round = (value: number) => Math.round(value * 100) / 100;
  const at = (rect: { left: number; top: number; width: number; height: number }): Rect =>
    [round(rect.left - origin.left), round(rect.top - origin.top), round(rect.width), round(rect.height)];
  const page = getComputedStyle(document.body);
  const looks: string[][] = [TEXT_LOOK.map(name => page[name])];
  const lookIds = new Map<string, number>();
  const frames: LastScreen["frames"] = [];
  const boxes: LastScreen["boxes"] = [];
  const lines: LastScreen["lines"] = [];
  type Frame = { id: number; left: number; top: number; right: number; bottom: number; hangs: boolean };
  const frame = (left: number, top: number, right: number, bottom: number, hangs: boolean): Frame => {
    frames.push([...at({ left, top, width: Math.max(0, right - left), height: Math.max(0, bottom - top) }), hangs]);
    return { id: frames.length - 1, left, top, right, bottom, hangs };
  };
  const outside = (rect: DOMRect, place: Frame) =>
    rect.bottom <= place.top || rect.top >= place.bottom || rect.right <= place.left || rect.left >= place.right;
  /** `line` carries what a link around the text underlines it with: the text itself doesn't say. */
  const lookOf = (style: CSSStyleDeclaration, line: string[]) => {
    const values = TEXT_LOOK.map((name, i) => i < line.length ? line[i] : style[name] === looks[0][i] ? "" : style[name]);
    const id = values.join("\n");
    const look = lookIds.get(id) ?? looks.push(values) - 1;
    lookIds.set(id, look);
    return look;
  };
  type Within = { place: Frame; line: string[]; dots: number | null; time?: string };
  const walk = (element: Element, within: Within, only = false) => {
    if (element.matches(NEVER)) return;
    const style = getComputedStyle(element);
    if (style.display === "none" || style.visibility !== "visible" || style.opacity === "0") return;
    const rect = element.getBoundingClientRect();
    const sized = style.display !== "contents" && rect.width > 0 && rect.height > 0;
    if (sized && outside(rect, within.place)) return;
    let { place, line, dots } = within;
    const time = element.localName === "time" ? element.getAttribute("datetime") ?? undefined : within.time;
    if (sized && (!CLEAR.test(style.backgroundColor) || style.borderWidth !== "0px")) {
      boxes.push({ in: place.id, at: at(rect), look: BOX_LOOK.map(name => style[name]) });
    }
    if (only) return;
    if (sized && style.overflow !== "visible") {
      if (style.textOverflow === "ellipsis") dots = rect.right;
      const next = { left: Math.max(place.left, rect.left), top: Math.max(place.top, rect.top), right: Math.min(place.right, rect.right), bottom: Math.min(place.bottom, rect.bottom) };
      const cuts = element.scrollHeight > element.clientHeight + 1 || next.right < rect.right || next.bottom < rect.bottom || next.top > rect.top;
      if (cuts) place = frame(next.left, next.top, next.right, next.bottom, place.hangs);
    }
    if (style.textDecorationLine !== "none") line = UNDERLINE.map(name => style[name]);
    if (sized && style.display === "list-item" && style.listStyleType !== "none" && rect.top >= place.top - 1) {
      const first = firstLine(element);
      if (first) lines.push({ in: place.id, at: at({ left: rect.left, top: first.top, width: rect.width, height: first.height }),
        look: lookOf(getComputedStyle(element, "::marker"), []), text: "", mark: [style.listStyleType, listNumber(element)] });
    }
    let look = -1;
    for (const child of element.childNodes) {
      if (child instanceof Element) walk(child, { place, line, dots, time });
      if (!(child instanceof Text) || !child.data.trim()) continue;
      for (const [raw, where] of textLines(child, rect, place)) {
        if (outside(where, place)) continue;
        if (look < 0) look = lookOf(style, line);
        const area = dots !== null && where.right > dots ? new DOMRect(where.left, where.top, dots - where.left, where.height) : where;
        lines.push({ in: place.id, at: at(area), look, text: style.whiteSpace.startsWith("pre") ? raw.replace(/\n$/, "") : raw.replace(/\s+/g, " "),
          ...(time && { time }), ...(area !== where && { dots: true as const }) });
      }
    }
  };
  const top = Math.max(origin.top, scroller.getBoundingClientRect().top);
  const dockTop = dock.getBoundingClientRect().top;
  const messages = frame(origin.left, top, origin.right, Math.max(top, dockTop), scroller.scrollHeight > scroller.clientHeight + 1);
  for (const element of scroller.querySelectorAll(COPIED)) {
    if (!element.parentElement?.closest(COPIED) && !element.closest(NEVER)) walk(element, { place: messages, line: [], dots: null });
  }
  const rows: LastScreen["rows"] = [];
  for (const row of threadRows(thread)) {
    const [, y, , height] = at(row.getBoundingClientRect());
    if (rows.length || y + height > 0) rows.push([rowName(row), y, height]);
  }
  const box = [...dock.querySelectorAll("[data-editor-autocomplete-anchor]")].at(-1) ?? dock;
  const whole: Copied = {
    window: [innerWidth, innerHeight, windowTheme()], thread: [origin.left, origin.top, origin.width, origin.height].map(round) as Rect,
    floor: round(box.getBoundingClientRect().top - origin.top), ground: groundOf(thread), rows, looks, frames, boxes, lines,
  };
  if (!card) return { whole, bare: whole };
  const { left, right, top: cardTop, bottom } = card.getBoundingClientRect();
  const within: Within = { place: frame(left - 8, cardTop - 8, right + 8, bottom + 8, true), line: [], dots: null };
  const others = boxes.length;
  // The box is always there, so that its place is kept. The words only when they are a plain question's.
  walk(card, within, true);
  const bare = { ...whole, frames: [...frames], boxes: [...boxes], lines: [...lines] };
  if (copyCard) {
    boxes.length = others;
    walk(card, within);
  }
  return { whole, bare };
}

/** The colour the thread stands on. */
function groundOf(element: Element | null): string {
  const color = element ? getComputedStyle(element).backgroundColor : "";
  return element && CLEAR.test(color) ? groundOf(element.parentElement) : color;
}

function firstLine(element: Element) {
  const range = document.createRange();
  range.selectNodeContents(element);
  return [...range.getClientRects()].find(rect => rect.width > 0);
}

function listNumber(element: Element) {
  const list = element.parentElement;
  if (list?.localName !== "ol") return 1;
  return (list as HTMLOListElement).start + [...list.children].indexOf(element);
}

/**
 * Saves this chat's last screen while the chat is open. The server is asked before the page reads the chat and again when
 * it stands there. Only if both answers are the same is the text known to belong to this chat and this sign-in.
 */
export function lastScreenKeeper(pathname: string, conversationId: string, agentRefs: string[], save: () => void) {
  // Without a build's stamp the page doesn't delete what the app is refused, so it saves nothing either.
  const key = browserBuildCommit() && !isSwitchedOff() ? lastScreenKey(pathname) : null;
  const addresses = agentRefs.map(ref => lastScreenKey(`/${pathname.split("/")[1]}/chats/${ref}`));
  const names = [...new Set([key, conversationId, ...addresses])].filter(name => name !== null);
  const opening = lastScreenOpening();
  let first = opening && opening.key === key && opening.mark === signInMark() ? opening.first : key ? confirmChat(pathname, names) : null;
  /** The sign-in under which this chat was opened. Under another one it is never saved, until it is opened again. */
  let mark = browserDataOwner() && signInMark();
  let yes: Confirmation | null = null;
  let asking = false;
  let last: ReturnType<typeof copyThread> = null;
  let turn = 0;
  let quietUntil = 0;
  let waiting: ReturnType<typeof setTimeout> | undefined;
  const ask = async (mine: number) => {
    const early = await first;
    mark ||= browserDataOwner() && signInMark();
    if (mark !== signInMark()) return;
    // A first question without a yes proves nothing: the chat may not have been there yet, or the answer got lost.
    const before = early ?? await (first = confirmChat(pathname, names));
    const now = before && await confirmChat(pathname, names);
    if (mine !== turn) return;
    if (now && before.mark === mark && now.mark === mark && now.facts.conversationId === conversationId && sameChatFacts(before.facts, now.facts)) yes = now;
    else {
      quietUntil = Date.now() + ASK_AGAIN_MS;
      if (now && key) removeLastScreen(key);
    }
  };
  /** Saves on the server's yes. Asks for one if there is none that counts, or as soon as it may. */
  const confirm = () => {
    clearTimeout(waiting);
    if (!key || asking) return;
    if (yes && confirmsSaving(yes)) return save();
    const wait = quietUntil - Date.now();
    // Longer than it can be: the clock was put back meanwhile.
    if (wait > 0 && wait <= ASK_AGAIN_MS) {
      waiting = setTimeout(confirm, wait);
      return;
    }
    // Refused, or back: if it is refused now, the next question waits. Only the first refusal after the opening doesn't.
    if (yes || turn) quietUntil = Date.now() + ASK_AGAIN_MS;
    yes = null;
    asking = true;
    const mine = turn;
    void ask(mine).finally(() => {
      if (mine !== turn) return;
      asking = false;
      if (yes) confirm();
    });
  };
  /** The page shows this chat no longer, or shows it again. */
  const stop = () => {
    turn++;
    clearTimeout(waiting);
    asking = false;
    yes = null;
  };
  return {
    confirm,
    stop,
    isAsking: () => asking,
    /** A chat was refused in some tab. A tab without a yes doesn't ask for that: refused tabs would ask each other on. */
    refused() { if (yes && !confirmsSaving(yes)) confirm(); },
    /** The page was put aside and comes back, or its live line does. What the server said before that no longer counts. */
    again() {
      stop();
      quietUntil = 0;
      confirm();
    },
    /**
     * A thread that is `same` as at the last save isn't read again: that costs time, and a page being left can have another
     * layout. If something in its card was chosen since, only the card's words are left out. Returns false if it wasn't
     * saved, for example because it doesn't stand at its newest message.
     */
    save(thread: HTMLElement, copyCard: boolean, same: boolean): boolean {
      if (!key || !yes || !confirmsSaving(yes)) return false;
      const withCard = copyCard && isUntouched(thread);
      if (!same) last = copyThread(thread, withCard);
      if (last) writeLastScreen(key, { facts: yes.facts, names, ...(withCard ? last.whole : last.bare) }, yes.askedAt);
      return last !== null;
    },
  };
}

/** After a no, or without an answer, an open chat waits this long before it asks again. */
const ASK_AGAIN_MS = 60_000;
const isSwitchedOff = () => document.querySelector('meta[name="paperclip-last-screen"][content="off"]') !== null;

/** The inline script starts expiry first. By the time the app starts, the server's switch is in the page too. */
export function startLastScreens() {
  if (isSwitchedOff()) endLastScreens();
}
