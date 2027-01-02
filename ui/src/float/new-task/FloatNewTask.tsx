import { useEffect, useRef, useState, type KeyboardEvent, type MouseEvent, type RefObject } from "react";
import { Ellipsis } from "lucide-react";
import { FloatButton } from "../parts";
import { takeNewTaskOpener } from "./opener";
import "./new-task.css";

/*
 * The New task window in the Float look: today's window, which at first asks only for what should get done.
 * Everything else it keeps: the same fields, defaults, draft and way of sending.
 */

const writingField = (window: HTMLElement) => window.querySelector<HTMLElement>('[contenteditable="true"]');
const PRESSABLE = 'button, a[href], input, select, textarea, [tabindex]';

/**
 * What the window keeps of its own: whether the rest of the fields are shown, which every opening starts without, and
 * where the keyboard is.
 */
export function useFloatNewTask(open: boolean) {
  const [all, setAll] = useState(false);
  const box = useRef<HTMLElement | null>(null);
  const waiting = useRef<MutationObserver | null>(null);
  const stopWaiting = () => { waiting.current?.disconnect(); waiting.current = null; };
  useEffect(() => { if (!open) { setAll(false); stopWaiting(); } }, [open]);
  useEffect(() => stopWaiting, []);

  const keyboard = {
    /** Into the writing field. On the first opening the field comes a moment after the window, so this waits for it. */
    onOpenAutoFocus(event: Event) {
      event.preventDefault();
      const window = event.target as HTMLElement;
      box.current = window;
      const enter = () => {
        const field = writingField(window);
        field?.focus();
        return Boolean(field);
      };
      if (enter()) return;
      window.focus();
      stopWaiting();
      waiting.current = new MutationObserver(() => {
        // Whoever moved on in the meantime stays where they are.
        if (document.activeElement !== window || enter()) stopWaiting();
      });
      waiting.current.observe(window, { childList: true, subtree: true, attributes: true, attributeFilter: ["contenteditable"] });
    },
    /** Back to what the window was opened from. */
    onCloseAutoFocus(event: Event) {
      const back = takeNewTaskOpener();
      if (!back) return;
      event.preventDefault();
      back.focus();
    },
    /** Tab leaves the writing field, or a keyboard would never get from it to the buttons. In a list it still indents. */
    onKeyDownCapture(event: KeyboardEvent<HTMLElement>) {
      if (event.key !== "Tab" || event.shiftKey || event.altKey || event.ctrlKey || event.metaKey) return;
      const target = event.target as HTMLElement;
      const field = target.closest('[contenteditable="true"]');
      // The key is the field's; where the cursor stands says whether it is in a list.
      const at = document.getSelection()?.anchorNode;
      const inList = (at instanceof Element ? at : at?.parentElement)?.closest("li");
      if (!field || inList || document.querySelector('[data-testid="mention-autocomplete-menu"]')) return;
      const reachable = Array.from(event.currentTarget.querySelectorAll<HTMLElement>(PRESSABLE))
        .filter((item) => item.tabIndex >= 0 && !item.matches(":disabled") && item.getClientRects().length > 0 && !field.contains(item));
      const next = reachable.find((item) => field.compareDocumentPosition(item) & Node.DOCUMENT_POSITION_FOLLOWING) ?? reachable[0];
      if (!next) return;
      event.preventDefault();
      event.stopPropagation();
      next.focus();
    },
  };

  return {
    all,
    keyboard,
    /** The button that shows the rest leaves. Whoever pressed it by keyboard goes back to the writing field. */
    showAll(event: MouseEvent) {
      setAll(true);
      if (event.detail === 0 && box.current) writingField(box.current)?.focus();
    },
  };
}

const SEND = '[data-testid="task-chat-composer-send"]';

/** Whether the writing field's own send button can be pressed: Start does exactly what it does, and only then. */
function useCanSend(body: RefObject<HTMLElement | null>) {
  const [can, setCan] = useState(false);
  useEffect(() => {
    const box = body.current;
    if (!box) return;
    const read = () => { const send = box.querySelector<HTMLButtonElement>(SEND); setCan(Boolean(send) && !send!.disabled); };
    read();
    const observer = new MutationObserver(read);
    observer.observe(box, { subtree: true, childList: true, attributeFilter: ["disabled"] });
    return () => observer.disconnect();
  });
  return can;
}

/** As the shared sheet's head: the title keeps the wider button's room on both sides, or takes a line of its own. */
function measureHead(head: HTMLDivElement | null) {
  if (!head) return;
  const measure = () => {
    const side = Math.max(...Array.from(head.querySelectorAll("button"), (button) => button.offsetWidth));
    const style = getComputedStyle(head);
    const room = head.clientWidth - 2 * (side + parseFloat(style.paddingLeft) + parseFloat(style.columnGap));
    head.style.setProperty("--float-sheet-side", `${side}px`);
    head.toggleAttribute("data-tight", room < 4 * parseFloat(style.fontSize));
  };
  measure();
  const observer = new ResizeObserver(measure);
  observer.observe(head);
  head.querySelectorAll("button").forEach((button) => observer.observe(button));
  return () => observer.disconnect();
}

export function FloatNewTaskHead({ title, start, body, onCancel, cancelDisabled }: {
  title: string;
  /** What the button does: an agent with the task in front of it starts at once. */
  start: "Start" | "Create";
  /** Holds the window's writing field, whose own send button does the sending. */
  body: RefObject<HTMLElement | null>;
  onCancel: () => void;
  cancelDisabled: boolean;
}) {
  const ready = useCanSend(body);
  return (
    <div className="fl-sheet-head" ref={measureHead}>
      <button type="button" onClick={onCancel} disabled={cancelDisabled}>Cancel</button>
      <h2 aria-hidden>{title}</h2>
      <button
        type="submit"
        disabled={!ready}
        onClick={() => body.current?.querySelector<HTMLButtonElement>(SEND)?.click()}
      >
        {start}
      </button>
    </div>
  );
}

/** Says where the task will go, and offers the rest of the fields. */
export function FloatNewTaskFoot({ facts, onMore }: { facts: (string | null | undefined | false)[]; onMore?: (event: MouseEvent) => void }) {
  const said = facts.filter(Boolean).join(" · ");
  if (!said && !onMore) return null;
  return (
    <div className="fl-new-task-foot">
      <p>{said}</p>
      {onMore ? <FloatButton onClick={onMore}><Ellipsis size={16} aria-hidden />More options</FloatButton> : null}
    </div>
  );
}
