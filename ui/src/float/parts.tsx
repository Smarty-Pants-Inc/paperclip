import { isValidElement, useEffect, useId, useRef, useState, type ButtonHTMLAttributes, type ReactElement, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { Check, ChevronRight, Undo2, X } from "lucide-react";
import { Dialog as DialogPrimitive, DropdownMenu as MenuPrimitive, Slot } from "radix-ui";
import { Dialog, DialogPortal } from "@/components/ui/dialog";
import { DropdownMenu, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { useMobileEntityPickerViewportStyle } from "@/hooks/useMobileEntityPickerViewportStyle";
import { Link } from "@/lib/router";

/** The page. Its title, headings, switches, groups and notes all begin at one left edge. */
export const Page = ({ children }: { children: ReactNode }) => <div className="fl-page">{children}</div>;

export function PageTitle({ title, note, picture, aside }: { title: ReactNode; note?: ReactNode; picture?: ReactNode; aside?: ReactNode }) {
  return (
    <header className="fl-title" data-picture={picture ? "" : undefined}>
      {picture}
      <div className="fl-title-text"><h1>{title}</h1>{note ? <p>{note}</p> : null}</div>
      {aside ? <div className="fl-title-aside">{aside}</div> : null}
    </header>
  );
}

/** A heading over a group. `count` stands at its right end. */
export const Heading = ({ children, count }: { children: ReactNode; count?: ReactNode }) => (
  <h2 className="fl-h">{children}{count === undefined ? null : <span>{count}</span>}</h2>
);
/** A line of small text under a group. */
export const Foot = ({ children }: { children: ReactNode }) => <p className="fl-foot">{children}</p>;
/** The switch between views at the left, a button at the right. */
export const Bar = ({ children }: { children: ReactNode }) => <div className="fl-bar">{children}</div>;
export const Group = ({ children }: { children: ReactNode }) => <div className="fl-group">{children}</div>;

/** The rounded square with an icon at the start of a row. */
export const Kind = ({ tone, children }: { tone?: "problem"; children: ReactNode }) => <span className="fl-kind" data-tone={tone}>{children}</span>;
export const Count = ({ children }: { children: ReactNode }) => <em className="fl-count not-italic">{children}</em>;

type RowProps = {
  title: ReactNode;
  note?: ReactNode;
  icon?: ReactNode;
  /** Shown inside the row, before the arrow: a time, a face, a number. Nothing that is pressed. */
  end?: ReactNode;
  /** Buttons of their own beside the row. */
  aside?: ReactNode;
  /** A row leads somewhere (`to`), does something (`onPress`), opens in place (`children`), or only tells something. */
  to?: string;
  onPress?: () => void;
  open?: boolean;
  onOpenChange?: (open: boolean) => void;
  children?: ReactNode;
};
export function Row({ title, note, icon, end, aside, to, onPress, open, onOpenChange, children }: RowProps) {
  const folds = children !== undefined;
  const [own, setOwn] = useState(false);
  const isOpen = folds && (open ?? own);
  // What is inside is drawn at the first opening and kept, so that half a written answer survives closing the row.
  const [drawn, setDrawn] = useState(isOpen);
  if (isOpen && !drawn) setDrawn(true);
  const id = useId();
  const inner = (
    <>
      {icon ? <span className="fl-row-icon">{icon}</span> : null}
      <span className="fl-row-text">
        <span className="fl-row-main"><b>{title}</b>{note ? <small>{note}</small> : null}</span>
        {end != null && end !== false ? <span className="fl-row-end">{end}</span> : null}
      </span>
      {to || onPress || folds ? <ChevronRight className="fl-chev" size={16} aria-hidden /> : null}
    </>
  );
  return (
    <div className="fl-item" data-open={isOpen}>
      <div className="fl-item-line">
        {to ? <Link className="fl-row" to={to}>{inner}</Link>
          : folds ? (
            <button type="button" className="fl-row" aria-expanded={isOpen} aria-controls={id} onClick={() => { setOwn(!isOpen); onOpenChange?.(!isOpen); }}>{inner}</button>
          )
          : onPress ? <button type="button" className="fl-row" onClick={onPress}>{inner}</button>
          : <div className="fl-row">{inner}</div>}
        {aside ? <div className="fl-row-aside">{aside}</div> : null}
      </div>
      {folds ? <div className="fl-fold" id={id} inert={!isOpen}><div>{drawn ? <div className="fl-fold-in">{children}</div> : null}</div></div> : null}
    </div>
  );
}

/** The switch between views of one page. */
export function Segments<T extends string>({ label, value, options, onChange }: { label: string; value: T; options: readonly { value: T; label: string }[]; onChange: (value: T) => void }) {
  return (
    <div className="fl-seg" role="group" aria-label={label}>
      {options.map((option) => (
        <button key={option.value} type="button" aria-pressed={option.value === value} onClick={() => onChange(option.value)}>{option.label}</button>
      ))}
    </div>
  );
}

type FloatButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & { ref?: React.Ref<HTMLButtonElement> };
/** `main` is the one thing to do on a page. With `asChild` a link wears the same look. */
export function FloatButton({ kind, asChild, className = "", ...props }: FloatButtonProps & { kind?: "main" | "danger"; asChild?: boolean }) {
  if (asChild && props.disabled && isValidElement<React.HTMLAttributes<HTMLElement>>(props.children)) {
    // A router link can navigate in its own handler, even without an href. Keep the label, not the destination
    // or either set of handlers. A disabled link is still announced, but isn't a tab stop.
    const child = props.children.props;
    return (
      <a role="link" aria-disabled="true" aria-label={child["aria-label"] ?? props["aria-label"]}
        id={child.id ?? props.id} title={child.title ?? props.title} style={{ ...props.style, ...child.style }}
        data-kind={kind} className={`fl-btn ${className} ${child.className ?? ""}`}
        onClick={(event) => event.stopPropagation()}>
        {child.children}
      </a>
    );
  }
  const Tag = asChild ? Slot.Root : "button";
  return <Tag {...(asChild ? {} : { type: "button" as const })} {...props} data-kind={kind} className={`fl-btn ${className}`} />;
}
export const RoundButton = ({ label, className = "", ...props }: FloatButtonProps & { label: string }) => (
  <button type="button" {...props} aria-label={label} className={`fl-round ${className}`} />
);

// How far a box has to scroll until a part of it is in sight. A part taller than the box is, once it fills it.
function outOfSight(part: Element, box: Element) {
  const [line, view] = [part.getBoundingClientRect(), box.getBoundingClientRect()];
  const [above, below] = [line.top - view.top, line.bottom - view.bottom];
  return above < 0 && below < 0 ? Math.max(above, below) : above > 0 && below > 0 ? Math.min(above, below) : 0;
}

// The title needs the wider button's space on BOTH sides, including after fonts or labels change. And the head
// stays where it is while the fields scroll, unless it is so tall by itself that they would have less than six lines.
// Whenever that or the window's height changes, as with a phone's keyboard, the field one is in stays in sight if it
// was. If somebody has scrolled away from it, nothing moves.
function measureSheetHead(head: HTMLDivElement | null) {
  const sheet = head?.closest<HTMLElement>(".fl-sheet");
  if (!head || !sheet) return;
  const buttons = Array.from(head.querySelectorAll("button"));
  const fields = head.nextElementSibling ?? sheet;
  const scroller = () => (sheet.hasAttribute("data-tall") ? sheet : fields);
  // What has to stay in sight: the whole line, and the field itself, for when a long name leaves no room for both.
  let kept: Element[] = [];
  let [place, size] = [0, 0];
  const line = () => {
    const field = document.activeElement;
    return field && fields.contains(field) ? [field.closest(".fl-field") ?? field, field] : [];
  };
  const inSight = (part: Element) => Math.abs(outOfSight(part, scroller())) < 1;
  const focused = () => { kept = line().filter(part => part === document.activeElement || inSight(part)); };
  const measure = () => {
    const side = Math.max(...buttons.map(button => button.offsetWidth));
    const style = getComputedStyle(head);
    const room = head.clientWidth - 2 * (side + parseFloat(style.paddingLeft) + parseFloat(style.columnGap));
    head.style.setProperty("--float-sheet-side", `${side}px`);
    head.toggleAttribute("data-tight", room < 4 * parseFloat(style.fontSize));
    // Against the height the window may have, not the one it has: with a single field it is low, and nothing is too tall.
    const tall = parseFloat(getComputedStyle(sheet).maxHeight) - head.offsetHeight < 6 * parseFloat(style.lineHeight);
    if (tall !== sheet.hasAttribute("data-tall")) {
      // The window scrolls as a whole now, or its fields alone do. Either way nothing moves under one's eyes.
      const from = scroller().scrollTop;
      sheet.toggleAttribute("data-tall", tall);
      scroller().scrollTop = from;
    }
    const box = scroller();
    const parts = line();
    parts.filter(part => kept.includes(part)).forEach(part => { box.scrollTop += outOfSight(part, box); });
    kept = parts.filter(part => kept.includes(part) || inSight(part));
    [place, size] = [box.scrollTop, box.clientHeight];
  };
  const scrolled = () => {
    const box = scroller();
    if (box.clientHeight !== size) return measure(); // the height has changed first, and what was in sight before counts
    if (box.scrollTop === place) return; // that was us
    place = box.scrollTop;
    kept = line().filter(inSight);
  };
  focused();
  measure();
  const observer = new ResizeObserver(measure);
  observer.observe(head);
  observer.observe(sheet);
  buttons.forEach(button => observer.observe(button));
  window.addEventListener("resize", measure);
  sheet.addEventListener("focusin", focused);
  sheet.addEventListener("scroll", scrolled, true); // from the fields' own box too
  return () => {
    observer.disconnect();
    window.removeEventListener("resize", measure);
    sheet.removeEventListener("focusin", focused);
    sheet.removeEventListener("scroll", scrolled, true);
  };
}

// A field or a button that is switched off or hidden while the keyboard is in it, like Done during a save, drops the
// keyboard onto the page behind, and no event tells. Then the window itself takes it.
function keepKeyboard(form: HTMLFormElement | null) {
  const sheet = form?.parentElement;
  if (!sheet) return;
  let frame = 0;
  const observer = new MutationObserver(() => {
    cancelAnimationFrame(frame);
    frame = requestAnimationFrame(() => {
      const at = document.activeElement;
      // The browser lets go of such a field a moment later, so ask the field itself too.
      const lost = !at || at === document.body || (sheet.contains(at) && (at.matches(":disabled") || at.checkVisibility?.({ visibilityProperty: true }) === false));
      if (lost && sheet.dataset.state === "open") sheet.focus({ preventScroll: true });
    });
  });
  observer.observe(form, { subtree: true, childList: true, attributeFilter: ["disabled", "hidden", "inert", "class", "style"] });
  return () => {
    observer.disconnect();
    cancelAnimationFrame(frame);
  };
}

type SheetProps = {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  children: ReactNode;
  cancel?: string;
  done?: string;
  /** Off while something is still missing or being saved. */
  ready?: boolean;
  /** The sheet stays open until its owner closes it, so that a failed save loses nothing. */
  onDone: () => void;
};
/** The small window in the middle of a computer's screen; on a phone, the sheet from below. */
export function FloatSheet({ open, onOpenChange, title, children, cancel = "Cancel", done = "Done", ready = true, onDone }: SheetProps) {
  const box = useRef<HTMLDivElement>(null);
  const opener = useRef<HTMLElement | null>(null);
  const viewport = useMobileEntityPickerViewportStyle(open);
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPortal>
        <DialogPrimitive.Overlay className="fl-scrim" />
        <DialogPrimitive.Content
          ref={box}
          className="fl-sheet"
          style={viewport}
          aria-describedby={undefined}
          onOpenAutoFocus={(event) => {
            event.preventDefault();
            // The sheet is opened by its owner, so it has to remember itself where the focus goes back to. An item of a
            // menu is gone by then; the button that opened the menu is still there.
            const from = document.activeElement as HTMLElement | null;
            opener.current = document.getElementById(from?.closest('[role="menu"]')?.getAttribute("aria-labelledby") ?? "") ?? from;
            const sheet = box.current;
            if (!sheet) return;
            for (const field of sheet.querySelectorAll<HTMLElement>(".fl-sheet-body :is(input, textarea, select, [contenteditable=true])")) {
              if (field.matches(":disabled, [readonly], [type=hidden]") || field.closest('[hidden], [inert], [aria-hidden=true], [aria-disabled=true]')) continue;
              if (!field.offsetWidth || !field.offsetHeight) continue;
              // Only the field's own opacity counts: the window itself is still fading in, from nothing.
              if (field.checkVisibility?.({ visibilityProperty: true }) === false || getComputedStyle(field).opacity === "0") continue;
              field.focus();
              if (document.activeElement === field) return;
            }
            // Radix traps subsequent focus changes, but it needs a focused element inside to return to.
            sheet.focus({ preventScroll: true });
          }}
          onCloseAutoFocus={(event) => { event.preventDefault(); opener.current?.focus({ preventScroll: true }); }}
        >
          <form
            ref={keepKeyboard}
            onSubmit={(event) => {
              event.preventDefault();
              event.stopPropagation(); // React passes it on to a form around the button that opened the sheet
              if (ready) onDone();
            }}
          >
            <div className="fl-sheet-head" ref={measureSheetHead}>
              <DialogPrimitive.Close type="button">{cancel}</DialogPrimitive.Close>
              <DialogPrimitive.Title>{title}</DialogPrimitive.Title>
              <button type="submit" disabled={!ready}>{done}</button>
            </div>
            <div className="fl-sheet-body">{children}</div>
          </form>
        </DialogPrimitive.Content>
      </DialogPortal>
    </Dialog>
  );
}
/** Name and field side by side, or stacked when the value would be cramped. */
export const Field = ({ label, children }: { label: string; children: ReactNode }) => <label className="fl-field"><span>{label}</span>{children}</label>;

export type FloatMenuItem = {
  label: string;
  icon?: ReactNode;
  onSelect?: () => void;
  to?: string;
  danger?: boolean;
  checked?: boolean;
  disabled?: boolean;
  /** A line of text above this item, behind a thin rule. */
  note?: string;
};
/** Opens beside `trigger`, one element that is pressed. */
export function FloatMenu({ trigger, head, items, side = "bottom", align = "end" }: { trigger: ReactElement; head?: string; items: readonly FloatMenuItem[]; side?: "top" | "bottom"; align?: "start" | "end" }) {
  const button = useRef<HTMLButtonElement>(null);
  // Radix names the menu after an id of its own, which a button with another id does not carry. A screen reader needs
  // that name, and so does a sheet opened from here, to find the button again. So ask the button when the menu opens.
  const name = (menu: HTMLElement | null) => { if (button.current?.id) menu?.setAttribute("aria-labelledby", button.current.id); };
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild ref={button}>{trigger}</DropdownMenuTrigger>
      <MenuPrimitive.Portal>
        <MenuPrimitive.Content ref={name} className="fl-menu" side={side} align={align} sideOffset={8} collisionPadding={12}>
          {head ? <h3>{head}</h3> : null}
          {items.map((item) => {
            const to = item.disabled ? undefined : item.to;
            const Item = item.checked === undefined ? MenuPrimitive.Item : MenuPrimitive.CheckboxItem;
            const inner = <>{item.icon}<span>{item.label}</span>{item.checked ? <Check size={16} aria-hidden /> : null}</>;
            return (
              <div key={item.label} role="none">
                {item.note ? <p>{item.note}</p> : null}
                <Item
                  asChild={!!to}
                  checked={item.checked}
                  disabled={item.disabled}
                  data-danger={item.danger ? "" : undefined}
                  onSelect={item.onSelect}
                >
                  {to ? <Link to={to}>{inner}</Link> : inner}
                </Item>
              </div>
            );
          })}
        </MenuPrimitive.Content>
      </MenuPrimitive.Portal>
    </DropdownMenu>
  );
}

/** Says at the bottom what was just done. It leaves by itself, but not while a pointer or the focus is on it. */
export function UndoNote({ text, eventId, onUndo, onClose, seconds = 6, className = "" }: {
  text: string | null;
  /** Change this for every announcement, even if its wording is unchanged. */
  eventId?: string | number;
  onUndo?: () => void;
  onClose: () => void;
  seconds?: number;
  className?: string;
}) {
  const [hovered, setHovered] = useState(false);
  const [focused, setFocused] = useState(false);
  const note = useRef<HTMLDivElement>(null);
  const previous = useRef<HTMLElement | null>(null);
  const close = useRef(onClose);
  close.current = onClose;
  useEffect(() => {
    if (!text) {
      setHovered(false);
      setFocused(false);
      previous.current = null;
      return;
    }
    // A focused button that goes when the next message has no Undo says nothing about it, so look where the focus is.
    if (hovered || (focused && note.current?.contains(document.activeElement))) return;
    const timer = setTimeout(() => {
      // A window blur can send a blur event without moving the document's active element.
      if (!note.current?.contains(document.activeElement)) close.current();
    }, seconds * 1000);
    return () => clearTimeout(timer);
  }, [eventId, text, hovered, focused, seconds]);

  function dismiss(undo?: () => void) {
    previous.current?.focus({ preventScroll: true });
    undo?.();
    onClose();
  }

  if (typeof document === "undefined") return null;
  return createPortal(
    // Keep the live region AND the buttons mounted across announcements; replace only the message.
    <div role="status">
      {text ? (
        <div
          ref={note}
          className={`fl-undo ${className}`}
          onPointerEnter={(event) => { if (event.pointerType === "mouse") setHovered(true); }}
          onPointerLeave={(event) => { if (event.pointerType === "mouse") setHovered(false); }}
          onFocus={(event) => {
            if (!event.currentTarget.contains(event.relatedTarget)) {
              // From nowhere: the browser's window came back to the front, and the way back is still the old one.
              if (event.relatedTarget instanceof HTMLElement) previous.current = event.relatedTarget;
              setFocused(true);
            }
          }}
          onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) setFocused(false); }}
        >
          <Check size={16} aria-hidden />
          <span key={eventId ?? text}>{text}</span>
          {onUndo ? <button type="button" onClick={() => dismiss(onUndo)}><Undo2 size={15} aria-hidden />Undo</button> : null}
          <button type="button" aria-label="Close" onClick={() => dismiss()}><X size={15} aria-hidden /></button>
        </div>
      ) : null}
    </div>,
    document.body,
  );
}

/** Nothing here. `picture` is an agent's face or an icon. An error that left the page empty takes this form too. */
export function Empty({ picture, title, children, action }: { picture?: ReactNode; title: string; children?: ReactNode; action?: ReactNode }) {
  return <div className="fl-empty">{picture}<h2>{title}</h2>{children ? <p>{children}</p> : null}{action}</div>;
}

/** Rows that are on their way. It shows after a fifth of a second, so that a quick answer brings no flicker. */
export function Loading({ rows = 3, label = "Loading" }: { rows?: number; label?: string }) {
  return (
    <div className="fl-group fl-loading" role="status" aria-label={label}>
      {Array.from({ length: rows }, (_, index) => (
        <div key={index} className="fl-item" aria-hidden>
          <div className="fl-row">
            <span className="fl-bone size-8" />
            <span className="fl-row-main"><span className="fl-bone h-3.5 w-2/5" /><span className="fl-bone h-3 w-3/5" /></span>
          </div>
        </div>
      ))}
    </div>
  );
}
