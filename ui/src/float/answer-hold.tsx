/**
 * What was answered, with Undo. While Float is on, an answer waits a few seconds before it is sent, because the server
 * cannot take an answer back. Undo stops it; the card is then as it was. The wait does not belong to the card: it goes on
 * when the row closes or another page opens, and leaving the app sends at once. It also waits while the mouse is on what
 * offers Undo, or the keyboard is in it, and then gives the full time again.
 *
 * Until the server has taken it, an answer keeps its place: no other view of the same card can send a second one.
 */
import { useEffect, useRef, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { isFloat } from "./float";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { bytesOf, sendingOnLeave } from "./leaving";
import { UndoNote } from "./parts";
import { HeldAnswer } from "./question-card";

export const HOLD_MS = 6000;
/** What a browser still sends for a page that is gone: 64 KiB for all requests together. A longer answer does not wait. */
const LEAVE_BYTES = 56_000;
/** So long an answer that was sent keeps its place, until each view of its card has heard of it. */
const SENT_MS = 10_000;

type Held = {
  key: string;
  words: string;
  /** Waits for Undo, is on its way, or was taken by the server. */
  phase: "held" | "sending" | "sent";
  bytes: number;
  send: () => void;
  undo: () => void;
  noted: boolean;
  button?: Element | null;
};

const held = new Map<string, Held>();
const listeners = new Set<() => void>();
const changed = () => listeners.forEach((listener) => listener());
const subscribe = (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; };

function sendAll() {
  const waiting = [...held.values()].filter((entry) => entry.phase === "held");
  if (!waiting.length) return;
  sendingOnLeave();
  waiting.forEach((entry) => entry.send());
}

let mounted = false;
function mount() {
  if (mounted) return;
  mounted = true;
  window.addEventListener("pagehide", sendAll);
  document.addEventListener("visibilitychange", () => { if (document.visibilityState === "hidden") sendAll(); });
  createRoot(document.body.appendChild(document.createElement("div"))).render(<HeldNote />);
}

// What the mouse last moved over. A card that only appears under a resting mouse is not held by it.
let pointed: EventTarget | null = null;
if (typeof document !== "undefined") {
  document.addEventListener("pointermove", (event) => { if (event.pointerType === "mouse") pointed = event.target; }, true);
  document.addEventListener("pointerout", (event) => { if (!event.relatedTarget) pointed = null; }, true);
}

/** True while somebody is at an answer's Undo: in its card, or in the note while that shows it. */
function attended(key: string) {
  const places = [...document.querySelectorAll(`[data-fl-held="${CSS.escape(key)}"]`)];
  const note = newest()?.key === key ? document.querySelector(".fl-undo") : null;
  return [...places, note].some((place) => !!place && ((pointed instanceof Node && place.contains(pointed)) || !!place.querySelector("button:focus")));
}

// The button that is being pressed right now. An answer given by a button takes its words and stands in its place.
let pressed: Element | null = null;
if (typeof document !== "undefined") {
  document.addEventListener("click", (event) => {
    if (!isFloat()) return;
    pressed = event.target instanceof Element ? event.target.closest("button") : null;
    setTimeout(() => { pressed = null; }, 0);
  }, true);
}

/**
 * Holds an answer for Undo, then sends it. Undo, or a second answer to the same card, rejects with an `AbortError`; what
 * `send` throws is passed on, and the card can be answered again. An answer that the browser could not send while the page
 * goes away, because it is too long or a picture has to be uploaded first, is sent at once and offers no Undo.
 */
export async function sendWithUndo<T>(key: string, words: string, send: () => T | Promise<T>, { button, bytes = 0 }: { button?: Element | null; bytes?: number } = {}): Promise<T> {
  const stopped = () => new DOMException("Taken back before it was sent.", "AbortError");
  if (held.has(key)) throw stopped();
  mount();
  const entry: Held = { key, words, button, bytes: bytes + 1_000, phase: "held", noted: true, send: () => {}, undo: () => {} };
  const put = (next: Partial<Held>) => { held.set(key, { ...held.get(key) ?? entry, ...next }); changed(); };
  // Only what waits goes in a page's last moment. An answer that is on its way takes no room from the next one.
  const used = [...held.values()].reduce((sum, one) => sum + (one.phase === "held" ? one.bytes : 0), 0);
  if (used + entry.bytes <= LEAVE_BYTES) {
    await new Promise<void>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      let until = Date.now() + HOLD_MS;
      const over = () => { clearTimeout(timer); return held.get(key)?.phase === "held"; };
      const goOn = () => { if (over()) { put({ phase: "sending" }); resolve(); } };
      const look = () => {
        if (attended(key)) until = Date.now() + HOLD_MS;
        if (Date.now() >= until) goOn();
        else timer = setTimeout(look, Math.min(200, until - Date.now()));
      };
      put({ send: goOn, undo: () => { if (over()) { held.delete(key); changed(); reject(stopped()); } } });
      look();
    });
  } else put({ phase: "sending" });
  try {
    const result = await send();
    put({ phase: "sent" });
    setTimeout(() => { held.delete(key); changed(); }, SENT_MS);
    return result;
  } catch (error) {
    held.delete(key);
    changed();
    throw error;
  }
}

export const useHeldAnswer = (key: string) => useSyncExternalStore(subscribe, () => held.get(key), () => undefined);

const newest = () => [...held.values()].reverse().find((entry) => entry.noted && entry.phase === "held");

/**
 * On a task or a chat the message field, and the cards on it, are docked at the foot. The note stands above them while it
 * shows: it follows a field that grows, a keyboard that pushes it up, and a way to another page. Elsewhere it keeps its
 * place at the foot.
 */
function useAboveField(shown: boolean) {
  useEffect(() => {
    if (!shown) return;
    let frame = 0;
    const place = () => {
      frame = requestAnimationFrame(place);
      const note = document.querySelector<HTMLElement>(".fl-undo");
      if (!note) return;
      // The height that fixed things hang from. A phone's keyboard can leave it as it is and cover its lower part.
      const { clientWidth: width, clientHeight: height } = document.documentElement;
      const middle = width / 2;
      // The page's own dock, which lies across the middle of the window; one beside it, in a panel, is left alone.
      let field: DOMRect | undefined;
      for (const dock of document.querySelectorAll('[data-testid="task-chat-composer-dock"]')) {
        const box = dock.getBoundingClientRect();
        if (box.height && box.top < height && box.left <= middle && box.right >= middle && !(field && field.top < box.top)) field = box;
      }
      // A dock that fills the screen leaves no room above it; the note then stays at the top edge.
      const bottom = field ? `${Math.round(Math.min(height - field.top + 8, height - note.offsetHeight - 8))}px` : "";
      const left = field ? `${field.left + field.width / 2}px` : "";
      if (note.style.bottom !== bottom) note.style.bottom = bottom;
      if (note.style.left !== left) note.style.left = left;
    };
    place();
    return () => cancelAnimationFrame(frame);
  }, [shown]);
}

function HeldNote() {
  const entry = useSyncExternalStore(subscribe, newest, () => undefined);
  useAboveField(!!entry);
  return (
    <UndoNote
      text={entry?.words ?? null}
      seconds={3600}
      onUndo={entry?.undo}
      // Closing the note only puts it away; the answer is still sent.
      onClose={() => { const now = entry && held.get(entry.key); if (now) { held.set(now.key, { ...now, noted: false }); changed(); } }}
      className={ANALYTICS_MASK_CLASS}
    />
  );
}

/** Holds the answer that the button being pressed gives, under the button's own words. */
function sendPressed<T>(key: string, words: string, send: () => T | Promise<T>, bytes?: number) {
  const button = pressed;
  return sendWithUndo(key, button?.textContent?.trim() || words, send, { button, bytes });
}

/** Whether an answer belongs to the card a mark stands in: one of its buttons gave it, or another view of the same card. */
function ofThisCard(mark: Element | null, entry: Held) {
  if (!mark) return false;
  if (entry.button && mark.parentElement?.contains(entry.button)) return true;
  const key = CSS.escape(entry.key);
  return !!mark.closest(`[data-interaction-id="${key}"], #coordinator-decision-${key}`);
}

/**
 * Stands first in a card's row of buttons. While the answer of one of them waits or is on its way, it says which was
 * chosen, with Undo as long as that is possible, and the buttons give way.
 */
export function HeldInstead() {
  const mark = useRef<HTMLSpanElement>(null);
  const entry = useSyncExternalStore(subscribe, () => [...held.values()].find((one) => ofThisCard(mark.current, one)), () => undefined);
  if (!isFloat()) return null;
  return (
    <>
      <span ref={mark} className="fl-held-mark" data-held={entry ? "" : undefined} hidden />
      {entry ? <HeldAnswer of={entry.key} label="You chose:" words={entry.words} phase={entry.phase} onUndo={entry.undo} /> : null}
    </>
  );
}

/** A button that answers: with Float on, what it does waits for Undo first. */
export function answerWithUndo(key: string, words: string, answer: { mutate: () => void; mutateAsync: () => Promise<unknown> }) {
  if (!isFloat()) return () => answer.mutate();
  // The card itself says what went wrong; here a refusal only gives its buttons back.
  return () => { void sendPressed(key, words, () => answer.mutateAsync()).catch(() => {}); };
}

const HELD = Symbol("held");
type Callback = (...args: never[]) => unknown;

function holds<F extends Callback>(act: F | undefined, key: string, words: string): F | undefined {
  if (!act || (act as { [HELD]?: boolean })[HELD]) return act;
  // The first argument is the card itself, which is not sent.
  const waited = (...args: Parameters<F>) => sendPressed(key, words, () => act(...args), bytesOf(args.slice(1)));
  return Object.assign(waited, { [HELD]: true }) as unknown as F;
}

type Answerable = { id: string; kind: string; payload?: unknown };

/**
 * The approve and decline of a card, held for Undo. Cards that may open another window when they are pressed (a secret,
 * a connection, Git access) keep acting at once, because a browser blocks a window that opens late.
 */
export function withAnswerUndo<A extends Callback, R extends Callback>(interaction: Answerable, accept: A | undefined, reject: R | undefined) {
  const payload = (interaction.payload ?? {}) as Record<string, unknown> & { acceptLabel?: string | null; rejectLabel?: string | null; target?: { type?: string; key?: string } };
  const opensElsewhere = !!payload.secretProposal || !!payload.connectionAuthorization || !!payload.projectGitAuthorization;
  const answers = ["request_confirmation", "request_checkbox_confirmation", "suggest_tasks"].includes(interaction.kind);
  if (!isFloat() || !answers || opensElsewhere) return { onAcceptInteraction: accept, onRejectInteraction: reject };
  return {
    onAcceptInteraction: holds(accept, interaction.id, payload.acceptLabel || "Approved"),
    onRejectInteraction: holds(reject, interaction.id, payload.rejectLabel || "Declined"),
  };
}
