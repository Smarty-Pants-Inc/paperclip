/**
 * The finished editor (ui/smarts-editor), as far as this page uses it. It is
 * AFFiNE's own code, so its types are written down here only where we rely on
 * them.
 */
declare module "smarts-editor" {
  import * as Yjs from "yjs";
  export { Yjs as Y };

  export interface ReadonlySignal<T> { readonly value: T; peek(): T; subscribe(fn: (value: T) => void): () => void }
  export class Signal<T> implements ReadonlySignal<T> { constructor(value: T); value: T; peek(): T; subscribe(fn: (value: T) => void): () => void }
  export function signal<T>(value: T): Signal<T>;
  export function computed<T>(fn: () => T): ReadonlySignal<T>;
  export function effect(fn: () => void | (() => void)): () => void;

  export type TemplateResult = { readonly _$litType$: unknown };
  export function html(strings: TemplateStringsArray, ...values: unknown[]): TemplateResult;
  export function svg(strings: TemplateStringsArray, ...values: unknown[]): TemplateResult;
  export const nothing: unique symbol;
  export function render(value: unknown, container: HTMLElement): unknown;
  export function repeat<T>(items: Iterable<T>, key: (item: T) => unknown, template: (item: T) => unknown): unknown;

  export interface Observed<T> { subscribe(fn: (value: T) => void): { unsubscribe(): void } }
  export class Subject<T> implements Observed<T> { next(value: T): void; subscribe(fn: (value: T) => void): { unsubscribe(): void } }

  export interface Awareness {
    clientID: number;
    getStates(): Map<number, Record<string, unknown>>;
    setLocalStateField(field: string, value: unknown): void;
    on(name: "change" | "update", fn: (changes: AwarenessChanges, origin: unknown) => void): void;
    off(name: "change" | "update", fn: (changes: AwarenessChanges, origin: unknown) => void): void;
  }
  export type AwarenessChanges = { added: number[]; updated: number[]; removed: number[] };
  export const awarenessProtocol: {
    applyAwarenessUpdate(awareness: Awareness, update: Uint8Array, origin: unknown): void;
    encodeAwarenessUpdate(awareness: Awareness, clients: number[]): Uint8Array;
    removeAwarenessStates(awareness: Awareness, clients: number[], origin: unknown): void;
  };

  export interface DocSource {
    name: string;
    pull(docId: string, state: Uint8Array): Promise<{ data: Uint8Array; state?: Uint8Array } | null>;
    push(docId: string, data: Uint8Array): Promise<void>;
    subscribe(cb: (docId: string, data: Uint8Array) => void, disconnect: (reason: string) => void): Promise<() => void>;
  }
  export interface AwarenessSource { connect(awareness: Awareness): void; disconnect(): void }
  export interface BlobSource {
    name: string;
    readonly: boolean;
    get(key: string): Promise<Blob | null>;
    set(key: string, value: Blob): Promise<string>;
    delete(key: string): Promise<void>;
    list(): Promise<string[]>;
  }

  export type ExtensionType = { setup(di: Container): void };
  export type Container = { addImpl(id: unknown, impl: unknown): void; override(id: unknown, impl: unknown): void };
  export type InlineText = {
    yText: Yjs.Text;
    length: number;
    toString(): string;
    toDelta(): { insert?: string; attributes?: Record<string, unknown> }[];
    format(index: number, length: number, format: Record<string, unknown>): void;
  };
  export const Text: new (value?: string) => InlineText;
  export type BlockModel = { id: string; flavour: string; props: Record<string, unknown>; text?: InlineText; children: BlockModel[] };
  export interface Store {
    readonly spaceDoc: Yjs.Doc;
    readonly root: BlockModel | null;
    readonly: boolean;
    load(): void;
    addBlock(flavour: string, props: object, parent?: string | null): string;
    get<T>(service: (new () => T) | { identifierName: string; variant: string }): T;
    getAllModels(): BlockModel[];
    getModelById(id: string): BlockModel | null;
    captureSync(): void;
    resetHistory(): void;
    dispose(): void;
  }
  export class TestWorkspace {
    constructor(options: { id: string; idGenerator: () => string; docSources?: { main: DocSource }; awarenessSources?: AwarenessSource[]; blobSources?: { main: BlobSource } });
    readonly doc: Yjs.Doc;
    readonly awarenessStore: { awareness: Awareness };
    readonly docSync: { onStatusChange: Observed<{ step: number }>; waitForLoadedRootDoc(): Promise<void>; waitForSynced(): Promise<void> };
    readonly meta: { initialize(): void };
    storeExtensions: ExtensionType[];
    start(): void;
    forceStop(): void;
    dispose(): void;
    createDoc(id: string): EditorDoc;
    getDoc(id: string): EditorDoc | null;
  }
  export type EditorDoc = { spaceDoc: Yjs.Doc; getStore(options: { id: string; readonly?: boolean }): Store };
  export const DocEngineStep: { Synced: number };
  export function nanoid(): string;

  export type EditorElement = HTMLElement & {
    doc: Store;
    mode: "page" | "edgeless";
    pageSpecs: ExtensionType[];
    switchEditor(mode: "page" | "edgeless"): void;
    readonly updateComplete: Promise<boolean>;
  };
  export const IS_MOBILE: boolean;
  export function effects(): void;
  export class StoreExtensionManager { constructor(extensions: unknown[]); get(scope: "store"): ExtensionType[] }
  export class ViewExtensionManager { constructor(extensions: unknown[]); configure(extension: unknown, options: object): void; get(scope: "page" | "mobile-page"): ExtensionType[] }
  export function getInternalStoreExtensions(): unknown[];
  export function getInternalViewExtensions(): (new () => { name: string })[];
  export const InlineCommentViewExtension: unknown;
  export const SlashMenuExtension: ExtensionType;
  export const defaultKeyboardToolbarConfig: { items: { groups?: { name: string }[] }[] };
  export function KeyboardToolbarConfigExtension(config: typeof defaultKeyboardToolbarConfig): ExtensionType;
  export function BlockFlavourIdentifier(flavour: string): { variant: string };
  export function ToolbarModuleExtension(module: { id: { variant: string }; config: { actions: { id: string; when: boolean | ((bar: { getCurrentModel(): BlockModel | null }) => boolean) }[] } }): ExtensionType;
  export const DataViewRootUILogic: { prototype: {
    setSelection(selection?: unknown): void;
    selection$: ReadonlySignal<unknown>;
    currentViewId$: ReadonlySignal<unknown>;
    setupViewChangeListener(): () => void;
  } };
  export const ColorScheme: { Light: "light"; Dark: "dark" };

  export type CommentId = string;
  export type BaseSelection = { blockId: string; is<T>(type: new () => T): this is T };
  export type TextPoint = { blockId: string; index: number; length: number };
  export const TextSelection: new (at?: { from: TextPoint; to: TextPoint | null }) => { from: TextPoint; to: TextPoint | null };
  export function CommentProviderExtension(provider: object): ExtensionType;
  export function EditorSettingExtension(options: { setting$: Signal<Record<string, unknown>> }): ExtensionType;
  export function FontConfigExtension(fonts: unknown[]): ExtensionType;
  export function ParseDocUrlExtension(options: { parseDocUrl: () => undefined }): ExtensionType;
  export const GeneralSettingSchema: { shape: Record<string, { parse(value: undefined): unknown }> };
  export class FeatureFlagService { setFlag(name: string, on: boolean): void }
  export const DocModeProvider: unknown;
  export const ThemeExtensionIdentifier: unknown;
  export const VirtualKeyboardProvider: unknown;
}

declare module "smarts-editor/css" {
  /** The address of the editor's stylesheet. */
  const href: string;
  export default href;
}
