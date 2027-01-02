import { useEffect, useLayoutEffect, useRef, useState, type FocusEvent, type KeyboardEvent, type PointerEvent, type ReactNode, type TouchEvent } from "react";
import { flushSync } from "react-dom";
import { closestCenter, DndContext, PointerSensor, useSensor, useSensors, type DragEndEvent, type Modifier } from "@dnd-kit/core";
import { arrayMove, horizontalListSortingStrategy, SortableContext, useSortable, verticalListSortingStrategy } from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import { Check, ChevronUp, GripVertical, Minus, Plus, SlidersHorizontal, X } from "lucide-react";
import { SortablePinnedDndList, SortablePinnedDndRow } from "@/components/SortablePinnedDnd";
import { Link, useLocation, useNavigate, useNavigationType } from "@/lib/router";
import { SIDEBAR_SCROLL_RESET_STATE } from "@/lib/navigation-scroll";
import { useBigLetters, useOver, useOwnPress } from "./over";
import { MOST, OWN, usePlaces, type Place } from "./places";
import { useTalk } from "./talk";
import "./phone.css";

/** The round button, the space beside it and the bar's own padding; then the least a place needs. */
const BESIDE = 74;
const PLACE = 50;
const count = (n: number) => (n > 99 ? "99+" : n);
const LATER = "Not loaded yet";
const spoken = (place: Place) => (place.badge ? `${place.label}, ${place.badge} ${place.badgeLabel}` : place.label);

/**
 * A place leads somewhere or does something. While the bar is being changed it does neither. The panel is shut before
 * something else opens, so that this finds the keyboard on the round button and gives it back there, not to what is gone.
 */
function Press({ place, onPress, children }: { place: Place; onPress: () => void; children: ReactNode }) {
  if (place.waits) return <button type="button" className="fl-press" disabled aria-label={LATER}>{children}</button>;
  const shared = { className: "fl-press", "aria-label": spoken(place), "aria-current": place.on ? ("page" as const) : undefined, draggable: false };
  return place.to
    ? <Link to={place.to} state={SIDEBAR_SCROLL_RESET_STATE} disableIssueQuicklook onClick={onPress} {...shared}>{children}</Link>
    : <button type="button" onClick={() => { flushSync(onPress); place.press?.(); }} {...shared}>{children}</button>;
}
const Face = ({ place, quiet }: { place: Place; quiet?: boolean }) => (
  <>
    <span className="fl-place-icon" aria-hidden>{place.icon}</span>
    <span className="fl-place-name">{place.label}</span>
    {place.badge && !quiet ? <em className="fl-badge" aria-hidden>{count(place.badge)}</em> : null}
  </>
);

/** One place while the bar is changed: a spot on the bar, or with big letters a `row` in the panel, which is moved by its grip. */
function EditPlace({ place, row, onOff, onMove }: { place: Place; row: boolean; onOff: () => void; onMove: (by: -1 | 1) => void }) {
  const { setNodeRef, listeners, transform, transition, isDragging } = useSortable({ id: place.key, disabled: { draggable: place.waits, droppable: false } });
  const [back, on] = row ? ["ArrowUp", "ArrowDown"] : ["ArrowLeft", "ArrowRight"];
  const onKeyDown = (event: KeyboardEvent) => {
    if (event.key !== back && event.key !== on) return;
    event.preventDefault();
    onMove(event.key === back ? -1 : 1);
  };
  return (
    <div ref={setNodeRef} className="fl-spot" data-dragging={isDragging || undefined} style={{ transform: CSS.Translate.toString(transform), transition }} {...(row ? {} : listeners)}>
      <button
        type="button" className="fl-press" data-spot={place.key} disabled={place.waits} aria-label={place.waits ? LATER : `Take ${place.label} off the bar`}
        aria-keyshortcuts={`${back} ${on}`} onClick={onOff} onKeyDown={onKeyDown}
      >
        <Face place={place} quiet />{place.waits ? null : <i className="fl-off" aria-hidden><Minus size={11} strokeWidth={3.4} /></i>}
      </button>
      {row ? <span className="fl-grip" aria-hidden {...listeners} {...quietTouch}><GripVertical /></span> : null}
    </div>
  );
}

/** Along the bar only, or up and down in a list, and never over the own Smarty, which stays first. */
const along = (row: boolean): Modifier => ({ transform, activeNodeRect: one, containerNodeRect: all }) => {
  const within = (by: number, least: number, most: number) => Math.min(most, Math.max(least, by));
  return {
    ...transform,
    x: row ? 0 : one && all ? within(transform.x, all.left - one.left, all.right - one.right) : transform.x,
    y: !row ? 0 : one && all ? within(transform.y, all.top - one.top, all.bottom - one.bottom) : transform.y,
  };
};
const SIDEWAYS = [along(false)];
const UPDOWN = [along(true)];

const quietTouch = { onTouchStart: (event: TouchEvent) => event.stopPropagation(), onTouchEnd: (event: TouchEvent) => event.stopPropagation() };

/**
 * The phone's one bar: up to five places of the person's own choice, and a round button for everything else. What does not
 * fit a narrow phone goes up behind that button by itself and stays chosen. `visible` is false while somebody reads back in
 * a conversation: then only the own Smarty stays, as a small button.
 */
export function PhoneBar({ visible }: { visible: boolean }) {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const talk = useTalk();
  const { every, bar, setBar, pinned, reorder, canChange, error, own } = usePlaces();
  const [open, setOpen] = useState<"shut" | "open" | "edit">("shut");
  const edit = open === "edit";
  const row = useRef<HTMLDivElement>(null);
  const panel = useRef<HTMLDivElement>(null);
  const list = useRef<HTMLDivElement>(null);
  const round = useRef<HTMLButtonElement>(null);
  const mini = useRef<HTMLButtonElement>(null);
  const root = useRef<HTMLDivElement>(null);
  const { big, probe } = useBigLetters();
  const ownPress = useOwnPress();
  const touch = useRef<{ x: number; y: number; top: boolean } | null>(null);
  const [fit, setFit] = useState(MOST);

  useLayoutEffect(() => {
    const element = row.current;
    if (!element) return;
    const measure = () => { if (element.clientWidth) setFit(Math.max(3, Math.min(MOST, Math.floor((element.clientWidth - BESIDE) / PLACE)))); };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const isOpen = open !== "shut";
  // It does not leave under a mouse that is on it, nor with the keyboard in it. A finger leaves neither behind.
  const [mouse, setMouse] = useState(false);
  const [keys, setKeys] = useState(false);
  const tucked = Boolean(talk) && !visible && !isOpen && !mouse && !keys;
  const stays = {
    onPointerEnter: (event: PointerEvent) => { if (event.pointerType === "mouse") setMouse(true); },
    onPointerLeave: () => setMouse(false),
    onFocus: (event: FocusEvent) => setKeys(event.target.matches(":focus-visible")),
    onBlur: (event: FocusEvent) => { if (!event.currentTarget.contains(event.relatedTarget)) setKeys(false); },
  };
  // Going somewhere closes the panel. A page that only puts its own address right, a moment after it opened, does not.
  const corrected = useNavigationType() === "REPLACE";
  useEffect(() => { if (!corrected) setOpen("shut"); }, [pathname, corrected]);
  // A finger on the panel moves the panel or nothing, never the page behind it.
  useLayoutEffect(() => {
    const element = list.current;
    if (!element || open === "shut") return;
    const measure = () => { element.dataset.scrolls = String(element.scrollHeight > element.clientHeight + 1); };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, [open, every]);
  useOver(isOpen, { parts: () => [root.current], into: () => panel.current, opener: () => round.current });
  // What was pressed goes from the panel to the bar or back, and the keyboard goes with it. It never falls out of the panel.
  const follow = useRef<string | null>(null);
  useLayoutEffect(() => {
    if (!isOpen) { follow.current = null; return; }
    const at = follow.current ? root.current?.querySelector<HTMLElement>(follow.current) : null;
    if (at) {
      follow.current = null;
      at.focus({ preventScroll: true });
      if (at.matches(":focus-visible")) at.scrollIntoView({ block: "nearest" });
    }
    if (document.activeElement === document.body) panel.current?.focus({ preventScroll: true });
  });
  useEffect(() => {
    if (!isOpen) return;
    const onKey = (event: globalThis.KeyboardEvent) => {
      if (event.key !== "Escape" || event.defaultPrevented || !(event.target === document.body || root.current?.contains(event.target as Node))) return;
      // While something is dragged, Escape only lets go of it.
      if (!root.current?.querySelector('[data-dragging], [data-sortable-handle-id][aria-pressed="true"]')) setOpen(edit ? "open" : "shut");
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [isOpen, edit]);
  useLayoutEffect(() => { if (list.current) list.current.scrollTop = 0; }, [open]);
  // The small button turns into the bar again, and the keyboard goes on at the same place.
  const wasMini = useRef(false);
  useLayoutEffect(() => {
    if (!tucked && (wasMini.current || document.activeElement === mini.current)) row.current?.querySelector<HTMLElement>(".fl-press")?.focus({ preventScroll: true });
    wasMini.current = false;
  }, [tucked]);

  const first = every.find((place) => place.key === OWN);
  const room = fit - (first ? 1 : 0);
  const chosen = bar.filter((key) => every.some((place) => place.key === key)).slice(0, MOST - (first ? 1 : 0));
  const shown = chosen.slice(0, room).map((key) => every.find((place) => place.key === key)!);
  const hidden = chosen.slice(room);
  const rest = every.filter((place) => place !== first && !shown.includes(place)).sort((a, b) => Number(hidden.includes(b.key)) - Number(hidden.includes(a.key)));
  const waiting = rest.reduce((sum, place) => sum + place.badge, 0);

  const shownKeys = shown.map((place) => place.key);
  // A new one takes the last place that can be seen and is loaded. One that a narrow phone only hides changes places with it.
  const out = shownKeys.length < room ? undefined : shown.findLast((place) => !place.waits)?.key;
  const canPut = shownKeys.length < room || Boolean(out);
  const putOn = (key: string) => {
    follow.current = `[data-spot="${window.CSS.escape(key)}"]`;
    const next = out ? shownKeys.map((other) => (other === out ? key : other)) : [...shownKeys, key];
    setBar([...next, ...(out && hidden.includes(key) ? [out] : []), ...hidden.filter((other) => other !== key)]);
  };
  const takeOff = (key: string) => {
    follow.current = `.fl-more [data-key="${window.CSS.escape(key)}"]`;
    setBar(chosen.filter((other) => other !== key));
  };
  const [said, setSaid] = useState("");
  const move = (key: string, to: number) => {
    const from = shownKeys.indexOf(key);
    if (from < 0 || to < 0 || to >= shownKeys.length || from === to) return;
    setBar([...arrayMove(shownKeys, from, to), ...hidden]);
    const before = first ? 1 : 0;
    setSaid(`${shown[from]!.label} is now number ${to + 1 + before} of ${shown.length + before}`);
  };
  const sensors = useSensors(useSensor(PointerSensor, { activationConstraint: { distance: 6 } }));
  const onDragEnd = ({ active, over }: DragEndEvent) => { if (over) move(String(active.id), shownKeys.indexOf(String(over.id))); };

  const shut = () => setOpen("shut");
  const tile = (place: Place) => edit
    ? <button key={place.key} type="button" className="fl-press" data-key={place.key} disabled={!canPut} aria-label={`Put ${place.label} on the bar`} onClick={() => putOn(place.key)}><Face place={place} quiet /><i className="fl-on" aria-hidden><Plus size={13} strokeWidth={3} /></i></button>
    : <Press key={place.key} place={place} onPress={shut}><Face place={place} /></Press>;
  // Where letters are too big for names on the bar, the panel has them all.
  const listed = (big && !edit ? every : rest).filter((place) => !place.waits);
  // The bar's own places while it is changed. Without room for names there they stand in the panel, by name.
  const spots = edit ? (
    <>
      {first ? <div className="fl-spot"><button type="button" className="fl-press" disabled aria-label={`${first.label} always stays`}><Face place={first} quiet /></button></div> : null}
      <div className="fl-spots" style={{ flexGrow: shown.length }}>
        <DndContext sensors={sensors} collisionDetection={closestCenter} modifiers={big ? UPDOWN : SIDEWAYS} autoScroll={false} onDragEnd={onDragEnd}>
          <SortableContext items={shownKeys} strategy={big ? verticalListSortingStrategy : horizontalListSortingStrategy}>
            {shown.map((place, index) => <EditPlace key={place.key} place={place} row={big} onOff={() => takeOff(place.key)} onMove={(by) => move(place.key, index + by)} />)}
          </SortableContext>
        </DndContext>
      </div>
    </>
  ) : null;
  const say = `Drag to change the order. Tap one to take it off, or tap one here to put it on. ${["Three", "Four", "Five"][fit - 3]} fit; a new one takes the last place.`;
  const inOrder = pinned.filter((place) => !place.waits);
  const pins = listed.filter((place) => place.pin);
  // In the own chat it leads to the latest message, by the conversation's own button for that.
  const backToOwn = () => {
    wasMini.current = mini.current?.matches(":focus-visible") ?? false;
    const latest = first?.on ? document.querySelector<HTMLButtonElement>('#main-content button[aria-label="Scroll to latest"]') : null;
    if (latest) latest.click();
    else if (first?.to) navigate(first.to);
  };

  return (
    <div ref={root} className="fl-phone" data-open={open} data-letters={big ? "big" : undefined}>
      {probe}
      <p className="sr-only" role="status">{edit ? said : ""}</p>
      {talk ? null : <i className="fl-phone-fade" aria-hidden />}
      <button type="button" className="fl-press fl-phone-veil" aria-label="Close" tabIndex={-1} onClick={shut} {...quietTouch} />
      <div
        ref={panel} className="fl-more" role={isOpen ? "dialog" : undefined} aria-label={edit ? "Change your bar" : "More"} tabIndex={-1}
        onTouchStart={(event) => { event.stopPropagation(); const at = event.touches[0]!; touch.current = { x: at.clientX, y: at.clientY, top: (list.current?.scrollTop ?? 0) <= 0 }; }}
        onTouchMove={(event) => {
          const from = touch.current;
          const at = event.touches[0]!;
          if (!from?.top || at.clientY - from.y < 60 || Math.abs(at.clientX - from.x) > 40) return;
          touch.current = null;
          shut();
        }}
        onTouchEnd={quietTouch.onTouchEnd}
      >
        <div ref={list} className="fl-more-list">
          <i className="fl-more-grip" aria-hidden />
          {edit ? <p className="fl-more-say"><b>Your bar</b>{big ? null : say}</p> : null}
          {edit && big ? <><div className="fl-on-bar">{spots}</div><p className="fl-more-say">{say}</p></> : null}
          <div className="fl-tiles">{listed.filter((place) => !place.pin).map(tile)}</div>
          {pins.length ? <><h3>Pinned</h3><div className="fl-pins">{pins.map(tile)}</div></> : null}
          {edit && canChange && inOrder.length > 1 ? (
            <>
              <h3>Order of your pins</h3>
              <div className="fl-pins fl-pins-order">
                <SortablePinnedDndList keys={inOrder.map((place) => place.key)} onReorder={reorder}>
                  {inOrder.map((place) => (
                    <SortablePinnedDndRow key={place.key} id={place.key} label={place.label} className="fl-pin-row" handleClassName="fl-grip" handleIconClassName="">
                      {(handle) => <><Face place={place} quiet /><span className="fl-pin-hold" {...quietTouch}>{handle}</span></>}
                    </SortablePinnedDndRow>
                  ))}
                </SortablePinnedDndList>
              </div>
            </>
          ) : null}
          {!edit && canChange ? <button type="button" className="fl-press fl-more-change" onClick={() => setOpen("edit")}><SlidersHorizontal size={16} aria-hidden />Change your bar</button> : null}
        </div>
        {error ? <p className="fl-more-error" role="alert">{error}</p> : null}
      </div>

      <nav
        ref={row} className="fl-bar-row" aria-label="Mobile navigation" data-tucked={tucked || undefined} inert={tucked} {...stays} {...ownPress}
        onTouchStart={(event) => { event.stopPropagation(); const at = event.touches[0]!; touch.current = { x: at.clientX, y: at.clientY, top: false }; }}
        onTouchMove={(event) => {
          const from = touch.current;
          const at = event.touches[0]!;
          if (isOpen || !from || from.y - at.clientY < 18 || Math.abs(at.clientX - from.x) > 30) return;
          touch.current = null;
          setOpen("open");
        }}
        onTouchEnd={quietTouch.onTouchEnd}
      >
        <div className="fl-bar-big fl-glass" data-edit={edit || undefined}>
          {!edit ? (first ? [first, ...shown] : shown).map((place) => <Press key={place.key} place={place} onPress={shut}><Face place={place} /></Press>)
            : big ? (first ? [first, ...shown] : shown).map((place) => <span key={place.key} className="fl-press" aria-hidden><Face place={place} quiet /></span>)
              : spots}
        </div>
        <button
          ref={round} type="button" className="fl-press fl-bar-round fl-glass" aria-haspopup="dialog" aria-expanded={isOpen}
          aria-label={edit ? "Done" : isOpen ? "Close" : waiting ? `More, ${waiting} new` : "More"}
          onClick={() => setOpen(edit || !isOpen ? "open" : "shut")}
        >
          {edit ? <Check size={24} strokeWidth={2.6} aria-hidden /> : isOpen ? <X size={22} aria-hidden /> : <ChevronUp size={24} aria-hidden />}
          {!isOpen && waiting ? <em className="fl-badge" aria-hidden>{count(waiting)}</em> : null}
        </button>
      </nav>
      {own && first ? <button ref={mini} type="button" className="fl-press fl-mini" aria-label={first.on ? "Back to the latest message" : `Open ${own.name}`} data-shown={tucked || undefined} inert={!tucked} onClick={backToOwn}>{first.icon}</button> : null}
    </div>
  );
}
