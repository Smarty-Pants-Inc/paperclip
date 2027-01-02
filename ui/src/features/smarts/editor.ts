/** AFFiNE's editor (BlockSuite, MIT) as a page: our services, our keyboard on phones, our comments. No canvas. */
import {
  ColorScheme, CommentProviderExtension, DataViewRootUILogic, type EditorElement, effects, type ExtensionType, FeatureFlagService, getInternalStoreExtensions,
  getInternalViewExtensions, html, InlineCommentViewExtension, IS_MOBILE, nothing, signal, type Store, StoreExtensionManager, ThemeExtensionIdentifier, ViewExtensionManager, VirtualKeyboardProvider,
} from "smarts-editor";

import type { Comments } from "./comments";
import { editorServices } from "./editor-services";
import { barsHere, isHere, partsHere } from "./not-here";
import { fitSlashMenu, keyboard, phoneExtensions } from "./phone";


/**
 * AFFiNE's table empties the page's selection as soon as it is drawn. So when
 * someone else, or an agent, adds a table, everyone who is typing loses their
 * cursor and the next words. A table now only empties a selection of its own.
 * (At our pinned commit: affine/data-view/src/core/data-view.ts.)
 */
function tablesLeaveCursorsAlone() {
  const table = DataViewRootUILogic.prototype;
  const set = table.setSelection;
  table.setSelection = function (selection) {
    if (selection || this.selection$.peek()) set.call(this, selection);
  };
  table.setupViewChangeListener = function () {
    let before = this.currentViewId$.peek();
    return this.currentViewId$.subscribe(now => {
      if (now !== before) this.setSelection(undefined);
      before = now;
    });
  };
}

/**
 * A picture on another site would be fetched by the browser of everybody who opens the document, and tell that site, or
 * AFFiNE's own server in between, who reads it. No menu here puts one in, but a document brought over from AFFiNE may
 * hold some. A card stays without its picture, a table's cell shows the address in words, and a piece of HTML says that it
 * isn't shown. Our security rules stop its styles and scripts anyway.
 * (At our pinned commit: affine/shared/src/adapters/middlewares/proxy.ts, affine/data-view/src/property-presets/image,
 * affine/blocks/embed/src/embed-html-block/embed-html-block.ts.)
 */
const NO_PICTURE = "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg'/%3E";
function cardsAskNobody(store: Store) {
  store.get<{ buildUrl: (picture: string) => string }>({ identifierName: "StoreExtension", variant: "image-proxy" }).buildUrl = () => NO_PICTURE;
}
function cellsAskNobody() {
  // The editor makes its cells known when it draws its first page, and this comes right after, before a cell is drawn.
  void customElements.whenDefined("affine-database-image-cell").then(({ prototype }) => {
    (prototype as { value?: string | null; render(): unknown }).render = function () { return this.value ?? nothing; };
  });
}

function htmlAsksNobody() {
  void customElements.whenDefined("affine-embed-html-block").then(({ prototype }) => {
    const block = prototype as { renderEmbed(inside: () => unknown): unknown; renderBlock(): unknown };
    block.renderBlock = function () { return this.renderEmbed(() => html`<div class="affine-html-empty">A piece of HTML. It isn’t shown here.</div>`); };
  });
}

/**
 * The bar over selected words stays away while nobody may write. A code block's own bar doesn't, because its code can
 * still be copied; only its button for a comment goes.
 * (At our pinned commit: affine/blocks/code/src/code-toolbar.)
 */
type CodeBar = { primaryGroups: { items: { type: string; when?: (bar: { doc: Store }) => boolean }[] }[]; firstUpdated(): void };
function readersGetNoCommentButton() {
  void customElements.whenDefined("affine-code-toolbar-widget").then(({ prototype }) => {
    const widget = prototype as CodeBar, { firstUpdated } = widget;
    widget.firstUpdated = function () {
      for (const group of this.primaryGroups) {
        group.items = group.items.map(item => (item.type === "comment" ? { ...item, when: bar => !bar.doc.readonly && (item.when?.(bar) ?? true) } : item));
      }
      firstUpdated.call(this);
    };
  });
}

/** The parts of a line's own editor that this file reaches into, at our pinned commit. */
type LineEditor = {
  readonly rootElement: HTMLElement | null;
  syncInlineRange: (range?: unknown) => void;
  readonly renderService: { _syncRemoteInlineRange: () => void };
};

/**
 * AFFiNE's editor puts the cursor back into its line after each letter that someone else writes there. It learns of a
 * click or an arrow key only a moment later, so now and then the cursor jumped back, and the next words landed in the
 * other person's line. A line now only puts back a cursor that is still in it. Returns what ends this.
 * (At our pinned commit: framework/std/src/inline/services/render.ts.)
 */
function cursorsStayWhereTheyWent(): () => void {
  const known = new WeakSet<LineEditor>();
  const look = () => {
    const at = getSelection()?.focusNode;
    const line = (at instanceof Element ? at : at?.parentElement)?.closest<HTMLElement & { inlineEditor?: LineEditor }>('rich-text')?.inlineEditor;
    if (!line || known.has(line)) return;
    known.add(line);
    const { syncInlineRange, renderService } = line, { _syncRemoteInlineRange } = renderService;
    let gone = false;
    renderService._syncRemoteInlineRange = () => {
      const now = getSelection();
      gone = !!(line.rootElement && now?.rangeCount && !now.getRangeAt(0).intersectsNode(line.rootElement));
      if (!gone) _syncRemoteInlineRange();
    };
    line.syncInlineRange = range => { // called right after, without a range
      if (!gone || range) syncInlineRange(range);
      gone = false;
    };
  };
  document.addEventListener('selectionchange', look);
  return () => document.removeEventListener('selectionchange', look);
}

let ready = false;
let managers: { store: StoreExtensionManager; view: ViewExtensionManager };
export function editorManagers() {
  if (!ready) {
    effects();
    tablesLeaveCursorsAlone();
    cellsAskNobody();
    htmlAsksNobody();
    readersGetNoCommentButton();
    managers = { store: new StoreExtensionManager(getInternalStoreExtensions()), view: new ViewExtensionManager(partsHere(getInternalViewExtensions())) };
    managers.view.configure(InlineCommentViewExtension, { enabled: true }); // without this, commented words are not marked
    if (IS_MOBILE) void fitSlashMenu();
    ready = true;
  }
  return managers;
}

/** The app's own light or dark, for the editor's parts that ask for it by name (open-smart.ts keeps it). */
export const scheme$ = signal<"light" | "dark">(ColorScheme.Light);

export function makeEditor(store: Store, comments: Comments | null): EditorElement {
  cardsAskNobody(store);
  const flags = store.get(FeatureFlagService);
  flags.setFlag('enable_mobile_keyboard_toolbar', true);
  flags.setFlag('enable_mobile_linked_doc_menu', true);
  flags.setFlag('enable_mobile_database_editing', true); // off by default in AFFiNE's own app
  const editor = document.createElement('affine-editor-container') as EditorElement;
  editor.doc = store;
  const ours: ExtensionType[] = [
    ...editorServices(editor),
    ...barsHere(),
    {
      setup: di => {
        di.addImpl(ThemeExtensionIdentifier, { getAppTheme: () => scheme$, getEdgelessTheme: () => scheme$ });
        di.addImpl(VirtualKeyboardProvider, keyboard);
      },
    },
    ...(comments ? [CommentProviderExtension(comments)] : []),
    ...(IS_MOBILE ? phoneExtensions : []),
  ];
  editor.pageSpecs = [...editorManagers().view.get(IS_MOBILE ? 'mobile-page' : 'page'), ...ours];
  editor.mode = 'page';
  return editor;
}

/** Where the bar over selected words doesn't fit, it takes a second row, so that its last buttons can be reached. */
const BAR_ROOM = 562;
const barInRows = new CSSStyleSheet();
barInRows.replaceSync(":host([data-narrow]) editor-toolbar:not([data-mobile='true']) { box-sizing: border-box; flex-wrap: wrap; height: auto; max-width: calc(100% - 20px); }");

/** Small fixes to the editor once it is on the page; its own code stays as AFFiNE wrote it. Returns what ends them. */
export function finishEditor(editor: EditorElement): () => void {
  const bar = editor.querySelector('affine-toolbar-widget');
  bar?.shadowRoot?.adoptedStyleSheets.push(barInRows);
  const room = new ResizeObserver(() => bar?.toggleAttribute('data-narrow', editor.clientWidth < BAR_ROOM));
  room.observe(editor);
  // Names only in the slash menu: quieter, and twice as much of it in view.
  const slash = editor.querySelector('affine-slash-menu-widget') as unknown as { configItemTransform?: (i: { name: string }) => object } | null;
  if (slash) slash.configItemTransform = item => ({ ...item, description: undefined, tooltip: undefined, ...(isHere(item) ? {} : { when: () => false }) });
  // The "+" beside the drag handle: at our pinned commit it is told to show only after it was placed,
  // so on the first hover of a block it stays hidden. Always "show"; the handle's own code hides both.
  const handle = editor.querySelector('affine-drag-handle-widget') as unknown as { requestUpdate(): void } | null;
  if (handle) {
    Object.defineProperty(handle, 'showAddBlockWidget', { configurable: true, get: () => true, set: () => {} });
    handle.requestUpdate();
  }
  const cursors = cursorsStayWhereTheyWent();
  return () => {
    room.disconnect();
    cursors();
  };
}
