// What a phone needs that AFFiNE's editor leaves out: a page that keeps its
// size, the "/" menu, a keyboard bar that stays clear of iOS's own, and Android's
// open words. On a desktop none of this runs.
import { effect, type ExtensionType, signal, SlashMenuExtension } from "smarts-editor";

/**
 * The browser counts the keyboard, and iOS's own bar above it (arrows, check mark), as covered. Safari also floats a small
 * address over the lowest 14px of what it calls visible. A page can't tell Safari from a browser window inside another app.
 */
const CLEAR = /iPhone|iPod/.test(navigator.userAgent) ? 16 : 0;

export const keyboard = { visible$: signal(false), height$: signal(0), staticHeight$: signal(0), appTabSafeArea$: signal('env(safe-area-inset-bottom, 0px)') };

/** Where things with position: fixed really are. */
const fixed = document.createElement('div');
fixed.style.cssText = 'position:fixed;inset:0;visibility:hidden;pointer-events:none';

/**
 * The part of the page that can be seen, in the coordinates of getBoundingClientRect.
 * iOS moves the page up behind an open keyboard, so this measures where the page is.
 * innerHeight is no help: it changes with the zoom (a covered bar on a real iPhone).
 */
function visiblePart() {
  const vv = window.visualViewport!;
  const top = vv.pageTop + document.documentElement.getBoundingClientRect().top;
  return { top, bottom: top + vv.height };
}

/** The part that nothing covers: neither the keyboard, nor the browser, nor the bars above and below. */
function freePart() {
  const { top, bottom } = visiblePart();
  const head = document.querySelector('.smarts .docbar')?.getBoundingClientRect().bottom ?? top;
  const bar = document.documentElement.hasAttribute('data-smarts-menu-first') ? null : document.querySelector('.keyboard-toolbar')?.getBoundingClientRect();
  return { top: Math.max(top, head), bottom: Math.min(bottom - (keyboard.visible$.value ? CLEAR : 0), bar?.height ? bar.top : Infinity) };
}

/** To an exact place: on an iPhone, Safari carries out this page's scrollBy twice. */
const scrollDown = (page: Element | null | undefined, by: number) => page && (page.scrollTop += by);

/**
 * Android's keyboards keep a word open while it is typed. With each letter the editor asks the page anew which text the word
 * is to replace, and from the second letter on the answer includes the open word itself, which isn't in the document yet. So
 * it took away as many letters behind the cursor, and on an empty line it lost the word. The first answer is the right one,
 * and the editor keeps it if it doesn't hear of the later letters. It gets the whole word at the end.
 */
function keepWordsAroundAnOpenOne(signal: AbortSignal) {
  if (!/Android \d/.test(navigator.userAgent)) return; // as the editor itself decides it
  let open = false;
  for (const edge of ['compositionstart', 'compositionend']) document.addEventListener(edge, () => (open = false), { capture: true, signal });
  document.addEventListener('beforeinput', ev => {
    if (ev.inputType !== 'insertCompositionText' || !(ev.target instanceof Element && ev.target.closest('.smarts, [data-smarts-float]'))) return;
    if (open) ev.stopImmediatePropagation();
    open = true;
  }, { capture: true, signal });
}

/** While a document is open on a phone. Returns what puts the app back as it was. */
export function preparePhone(): () => void {
  const off = new AbortController();
  keepWordsAroundAnOpenOne(off.signal);
  // Safari ignores the page's own limit for a pinch, so the gesture itself is refused. smarts.css does the same
  // with touch-action, and this limit stops the zoom iOS does by itself on a field with small text.
  const viewport = document.querySelector<HTMLMetaElement>('meta[name=viewport]');
  const before = viewport?.content;
  if (viewport) viewport.content = 'width=device-width, initial-scale=1, minimum-scale=1, maximum-scale=1, user-scalable=no, viewport-fit=cover, interactive-widget=resizes-content';
  for (const pinch of ['gesturestart', 'gesturechange']) document.addEventListener(pinch, ev => ev.preventDefault(), { passive: false, signal: off.signal });

  const vv = window.visualViewport;
  const root = document.documentElement;
  document.body.append(fixed);
  if (vv) {
    let tallest = 0;
    const measure = () => {
      tallest = Math.max(tallest, window.innerHeight);
      const open = tallest - vv.height * vv.scale > 140;
      const covered = Math.max(0, Math.round(fixed.getBoundingClientRect().bottom - visiblePart().bottom));
      keyboard.height$.value = open ? covered + CLEAR : 0;
      if (open) keyboard.staticHeight$.value = Math.round(tallest - vv.height);
      keyboard.visible$.value = open;
      root.toggleAttribute('data-smarts-keyboard', open);
      // For our own sheets at the bottom of the screen.
      root.style.setProperty('--sm-keyboard', `${keyboard.height$.value}px`);
      root.style.setProperty('--sm-visible', open ? `${Math.round(vv.height) - CLEAR}px` : '100dvh');
      // On its side, a phone has no room for a bar as well. "/" does without it.
      root.toggleAttribute('data-smarts-tight', open && vv.height < 260);
    };
    measure();
    vv.addEventListener('resize', measure, { signal: off.signal });
    vv.addEventListener('scroll', measure, { signal: off.signal });
    window.addEventListener('orientationchange', () => (tallest = 0), { signal: off.signal });
  }
  return () => {
    off.abort();
    fixed.remove();
    if (viewport && before !== undefined) viewport.content = before;
    for (const name of ['data-smarts-keyboard', 'data-smarts-tight', 'data-smarts-menu-first']) root.removeAttribute(name);
    for (const name of ['--sm-keyboard', '--sm-visible']) root.style.removeProperty(name);
  };
}

const rectOf = (range: Range | null | undefined, inside: Element | null | undefined) => {
  const rect = range?.getClientRects()[0] ?? range?.getBoundingClientRect();
  return rect?.height ? rect : inside?.getBoundingClientRect();
};

/** While someone types, their line stays above the bars: the browser only keeps it above the keyboard. */
export function keepLineInView(page: HTMLElement): () => void {
  const look = () => {
    const at = getSelection();
    if (!keyboard.visible$.peek() || !at?.isCollapsed || !at.focusNode || !page.contains(at.focusNode)) return;
    const from = at.focusNode instanceof Element ? at.focusNode : at.focusNode.parentElement;
    const line = rectOf(at.rangeCount ? at.getRangeAt(0) : null, from);
    const hidden = line ? line.bottom + 10 - freePart().bottom : 0;
    if (hidden > 0) scrollDown(from!.closest('.affine-page-viewport'), hidden);
  };
  let next = 0;
  const soon = () => {
    cancelAnimationFrame(next);
    next = requestAnimationFrame(look);
  };
  document.addEventListener('selectionchange', soon);
  const off = effect(() => void (keyboard.visible$.value && soon()));
  return () => {
    off();
    cancelAnimationFrame(next);
    document.removeEventListener('selectionchange', soon);
  };
}

/* ---- "/" ---- */

/** AFFiNE leaves its "/" menu out on phones, in favour of the bar above the keyboard. We have both. */
export const phoneExtensions: ExtensionType[] = [SlashMenuExtension];

/** The parts of AFFiNE's menu that this file reaches into, at our pinned commit. */
type SlashMenuItem = { group?: string; subMenu?: SlashMenuItem[]; description?: string; tooltip?: unknown };
type SlashMenu = HTMLElement & {
  readonly hasUpdated: boolean;
  items: SlashMenuItem[];
  inlineEditor: {
    rootElement: HTMLElement | null;
    toDomRange(range: unknown): Range | null;
    waitForUpdate(): Promise<void>;
    slots: { inputting: { subscribe(on: () => void): { unsubscribe(): void } } };
  };
  abortController: AbortController;
  _startRange: unknown;
  _position: { x: string; y: string; height: number } | null;
  _updateFilteredItems(): void;
};

/** AFFiNE's menu as it is, 280px wide. `rows`: with less height than this, the page makes room. */
const MENU = { width: 280, side: 12, gap: 8, rows: 240 };

/** Shows the menu under its line or above it, whichever has more room, between the top of what can be seen and the bars. */
function place(menu: SlashMenu, makeRoom = false) {
  if (!menu.isConnected) return;
  const { rootElement } = menu.inlineEditor;
  const page = rootElement?.closest('.affine-page-viewport');
  const find = () => {
    const line = rectOf(menu.inlineEditor.toDomRange(menu._startRange), rootElement);
    const free = freePart();
    return line && { line, free, above: line.top - free.top, below: free.bottom - line.bottom };
  };
  let at = find();
  if (at && makeRoom && (Math.max(at.above, at.below) < MENU.rows || at.above < 0 || at.below < 0)) {
    scrollDown(page, at.above - MENU.gap);
    at = find();
    // A small phone: the editor's bar steps aside while the menu is open.
    if (at && Math.max(at.above, at.below) < MENU.rows) document.documentElement.toggleAttribute('data-smarts-menu-first', true);
    at = find();
  }
  if (!at) return;
  const { line, free } = at;
  const box = fixed.getBoundingClientRect();
  const x = Math.max(MENU.side, Math.min(line.left - box.left, box.width - MENU.width - MENU.side));
  const top = Math.max(line.bottom, free.top) + MENU.gap, bottom = Math.min(line.top, free.bottom) - MENU.gap;
  menu._position = at.below >= at.above
    ? { x: `${x}px`, y: `${top - box.top}px`, height: free.bottom - MENU.gap - top }
    : { x: `${x}px`, y: `calc(${bottom - box.top}px - 100%)`, height: bottom - MENU.gap - free.top };
}

/** Fits AFFiNE's menu to a phone, as soon as the editor defines it. Call once. */
export async function fitSlashMenu() {
  const menu = (await customElements.whenDefined('affine-slash-menu')).prototype as SlashMenu & { willUpdate(): void };
  // In place of AFFiNE's own placing, which goes by the size of the window. Before the menu is first drawn:
  menu.willUpdate = function (this: SlashMenu) {
    if (this.hasUpdated) return;
    // A second menu beside the first has no room on a phone: its items stand in the list.
    const more = this.items.flatMap(item => (item.subMenu ? item.subMenu.map(sub => ({ ...sub, group: item.group, description: undefined, tooltip: undefined })) : []));
    this.items = [...this.items.filter(item => !item.subMenu), ...more];
    const { signal } = this.abortController; // ends with the menu
    signal.addEventListener('abort', () => document.documentElement.removeAttribute('data-smarts-menu-first'));
    // Safari brings the cursor back into view after each letter; only then is it clear where the line is.
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (signal.aborted) return;
      place(this, true);
      this.inlineEditor.rootElement?.closest('.affine-page-viewport')?.addEventListener('scroll', () => place(this), { signal, passive: true });
      const off = effect(() => {
        void keyboard.height$.value;
        void keyboard.visible$.value;
        requestAnimationFrame(() => !signal.aborted && place(this));
      });
      signal.addEventListener('abort', off);
    }));
    // A phone's keyboard doesn't always say which key was pressed: go by what was written.
    const typed = this.inlineEditor.slots.inputting.subscribe(() => void this.inlineEditor.waitForUpdate().then(() => !signal.aborted && this._updateFilteredItems()));
    signal.addEventListener('abort', () => typed.unsubscribe());
  };
}
