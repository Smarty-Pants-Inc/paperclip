import "./smarts.css";

import { type Awareness, computed, DocEngineStep, type EditorDoc, effect, IS_MOBILE, nanoid, type ReadonlySignal, signal, type Store, TestWorkspace, Text, Y } from "smarts-editor";

import { Comments } from "./comments";
import { Connection } from "./connection";
import { editorManagers, makeEditor, scheme$ } from "./editor";
import { KeptWords } from "./kept-words";
import { lengthOf, LONG, middleOf, type Place, split } from "./long";
import { onlyOneDocument } from "./not-here";
import { hue } from "./people";
import { keepLineInView, preparePhone } from "./phone";
import { backTo } from "./restore";
import { type Around, type Help, type Here, type SaveState, Shell, type View } from "./shell";
import { liveAddress, type Smart, SmartRefusal, smartsApi } from "./smarts-api";
import { LiveDocs, LivePeople, Pictures } from "./sources";

/** The document's page; the root part holds its comments. */
const PAGE = "page";
const RETRY_MOST_MS = 4_000;
/** The new document has to have its part within this long, or nothing is taken from the old one. */
const SPLIT_MS = 60_000;
/** Where "Not now" was said, and how long the document was then. It is asked again once it has grown by a quarter. */
const notNow = new Map<string, number>();

export type OpenSmart = { setView: (view: View) => void; close: () => void };

/** The app's light or dark, while a document is open. The editor's own parts read it from the page's root element. */
function followTheme(root: HTMLElement) {
  const html = document.documentElement;
  const apply = () => {
    const dark = html.classList.contains("dark");
    html.dataset.theme = root.dataset.theme = scheme$.value = dark ? "dark" : "light";
  };
  const watch = new MutationObserver(apply);
  watch.observe(html, { attributes: true, attributeFilter: ["class"] });
  apply();
  return () => { watch.disconnect(); delete html.dataset.theme; };
}

/** The editor hangs its menus on the body. They get our styles in place of the app's (smarts.css). */
function markFloats() {
  const mark = (node: Node) => {
    if (node instanceof HTMLElement && (node.localName.includes("-") || /(^|\s)(affine|blocksuite)/.test(node.className))) node.dataset.smartsFloat = "";
  };
  const watch = new MutationObserver(all => all.forEach(({ addedNodes }) => addedNodes.forEach(mark)));
  watch.observe(document.body, { childList: true });
  return () => watch.disconnect();
}

const until = (check: () => boolean, on: (look: () => void) => () => void) =>
  check() ? Promise.resolve() : new Promise<void>(done => { const off = on(() => { if (check()) { off(); done(); } }); });

/** Each value a signal gets from now on, not the one it has. */
const changesOf = (one$: ReadonlySignal<unknown>) => (happened: () => void) => {
  let now = true;
  return one$.subscribe(() => { if (now) now = false; else happened(); });
};

/** The first of these to happen, each listened for from now on. */
const next = (...listen: ((happened: () => void) => () => void)[]) => new Promise<void>(done => {
  const offs = listen.map(on => on(() => { offs.forEach(off => off()); done(); }));
});

/**
 * An empty document gets its first lines once, from whoever opens it first; the service lets one page at a time do that.
 * The others don't ask again by the clock: the service tells them when the lines are there, or that it may be their turn.
 * Whoever was refused because the document was locked just then asks again when their right to write changes.
 */
async function seedOnce(ws: TestWorkspace, conn: Connection, smart: Smart) {
  for (let failed = 0; !conn.isOver; ) {
    await conn.ensureOpen().catch(() => {});
    if (!conn.isOpen) { await next(conn.onOpen.bind(conn)); continue; }
    await until(() => conn.may$.peek().write, look => conn.may$.subscribe(() => queueMicrotask(look)));
    // From before the question on, so that no signal falls between its answer and the wait.
    const signal = next(it => conn.onMessage(msg => { if (msg.t === "seed-changed") it(); }), conn.onOpen.bind(conn), changesOf(conn.may$));
    const seed = await conn.request({ t: "seed" }).catch(() => null);
    if (seed?.done) return;
    if (seed ? !seed.granted : !conn.isOpen) { await signal; continue; }
    if (seed) {
      ws.meta.initialize();
      const store = (ws.getDoc(PAGE) ?? ws.createDoc(PAGE)).getStore({ id: PAGE });
      store.load();
      await ws.docSync.waitForSynced();
      if (!store.root) {
        const page = store.addBlock("affine:page", { title: new Text(smart.title) });
        store.addBlock("affine:surface", {}, page);
        store.addBlock("affine:paragraph", {}, store.addBlock("affine:note", {}, page));
      }
      store.resetHistory();
      await ws.docSync.waitForSynced();
      if ((await conn.request({ t: "seeded" }).catch(() => null))?.ok) return;
    }
    // The service couldn't save it. Once more, after a pause that grows.
    await new Promise(r => setTimeout(r, Math.min(400 * 2 ** failed++, RETRY_MOST_MS)));
  }
}

/** Opens a living document in `root`. The returned object moves it and closes it; closing undoes everything. */
export function openSmart(root: HTMLElement, id: string, view: View, around: Around): OpenSmart {
  root.classList.add("smarts");
  const offs: (() => void)[] = [followTheme(root), markFloats()];
  /** The editor's own objects, let go once nothing on the page uses them any more. */
  const last: (() => void)[] = [];
  if (IS_MOBILE) offs.push(preparePhone());
  let now = view;
  let shell = new Shell(root, around, view);
  offs.push(() => shell.close());
  let closed = false;

  const run = async () => {
    let smart: Smart;
    try { smart = await smartsApi.get(id); }
    catch (err) {
      if (closed) return;
      const refusal = err instanceof SmartRefusal ? err : null;
      shell.stop("This document can’t be opened", refusal?.message ?? "Paperclip didn’t answer. Check your connection and try again.", refusal?.status === 404 ? undefined : retry);
      return;
    }
    if (!closed) await start(smart);
  };
  const retry = () => {
    if (closed) return;
    shell = new Shell(root, around, now);
    void run();
  };

  const start = async (smart: Smart) => {
    const user = smart.you;
    const conn = new Connection(liveAddress(smart.id), user.id);
    conn.may$.value = smart.may;
    offs.push(() => conn.close());
    // A live connection that doesn't open never says why. Paperclip does, so it is asked after each try that failed.
    // Only its own no ends the document. An error, or no answer in time, is neither yes nor no.
    const askWhy = async () => {
      try { conn.isStill((await smartsApi.get(smart.id, AbortSignal.timeout(RETRY_MOST_MS))).you.id); }
      catch (err) { if (err instanceof SmartRefusal && err.ends) conn.end(err.ends, err.message); }
    };
    let trying = false;
    const openAgain = async () => {
      if (trying) return; // a try that failed closes the connection too
      trying = true;
      for (let wait = 250; !conn.isOver && !conn.isOpen; wait = Math.min(wait * 2, RETRY_MOST_MS)) {
        await new Promise(r => setTimeout(r, wait));
        if (!conn.isOver) await conn.ensureOpen().catch(askWhy);
      }
      trying = false;
    };
    conn.onClose(() => void openAgain());
    // Until the document is there its place would be empty. That can take 20 seconds while the service starts again, and nothing says so then.
    shell.wait("One moment", "This document isn’t here yet. It opens by itself as soon as it can.");

    const managers = editorManagers();
    const source = new LiveDocs(conn);
    const pictures = new Pictures(smart, words => shell.say(words, 8_000));
    const ws = new TestWorkspace({ id: smart.id, idGenerator: nanoid, docSources: { main: source }, awarenessSources: [new LivePeople(conn)], blobSources: { main: pictures } });
    ws.storeExtensions = managers.store.get("store");
    onlyOneDocument(ws, PAGE);
    const awareness: Awareness = ws.awarenessStore.awareness;
    awareness.setLocalStateField("user", { id: user.id, name: user.name });

    offs.push(effect(() => {
      const ended = conn.ended$.value;
      if (!ended) return;
      ws.forceStop();
      if (ended.how === "crowded") return shell.stop("This document isn’t open", ended.say, retry);
      shell.stop(ended.how === "gone" ? "This document is closed to you now" : ended.how === "deleted" ? "This document is gone" : "Smarts are off", ended.say);
    }));
    ws.start();
    offs.push(() => ws.forceStop());
    last.push(() => { ws.dispose(); ws.doc.destroy(); });

    // What somebody typed and the service hasn't saved stays in this browser, until it has.
    const words = new KeptWords(user.id, smart.id);
    offs.push(() => void words.close());
    const synced$ = signal(false);
    ws.docSync.onStatusChange.subscribe(({ step }) => (synced$.value = step === DocEngineStep.Synced));
    const sync$ = computed<SaveState>(() =>
      conn.full$.value ? "full" : !conn.open$.value ? "offline" : !conn.may$.value.write ? "reading" : conn.unsaved$.value > 0 || !synced$.value || words.waits$.value ? "saving" : "saved");
    const save$ = computed<SaveState>(() => (sync$.value === "saved" && (words.broken$.value || words.unread$.value) ? "partly" : sync$.value));

    await ws.docSync.waitForLoadedRootDoc();
    if (conn.may$.peek().write) await seedOnce(ws, conn, smart);
    await until(() => !!ws.getDoc(PAGE), look => (ws.doc.on("update", look), () => ws.doc.off("update", look)));
    const doc: EditorDoc = ws.getDoc(PAGE)!;
    const store: Store = doc.getStore({ id: PAGE });
    store.load();
    await until(() => !!store.root, look => (doc.spaceDoc.on("update", look), () => doc.spaceDoc.off("update", look)));
    last.push(() => { store.dispose(); doc.spaceDoc.destroy(); });
    if (closed || conn.isOver) return;

    const parts = new Map([[ws.doc.guid, ws.doc], [doc.spaceDoc.guid, doc.spaceDoc]]);
    // Who may only read just now can't send what was left behind. It waits, and goes in once they may write again.
    const recover = async () => {
      if (!conn.may$.peek().write) return words.look();
      await words.putBack(parts);
      if (sync$.peek() === "saved") words.saved(); // the service had all of it already
    };
    await recover();
    for (const [part, ydoc] of parts) {
      const keep = (data: Uint8Array, _origin: unknown, _doc: Y.Doc, change: Y.Transaction) => { if (change.local) words.keep(part, data); };
      ydoc.on("update", keep);
      offs.push(() => ydoc.off("update", keep));
    }
    offs.push(effect(() => { if (sync$.value === "saved") words.saved(); }));
    offs.push(effect(() => { if (conn.may$.value.write && words.waits$.value) void recover(); }));

    const together = (change: () => void) => source.together([...parts.values()], change);
    const comments = new Comments(ws.doc, store, user, together);
    const editor = makeEditor(store, comments);
    offs.push(effect(() => { store.readonly = !conn.may$.value.write; }));
    // Locked, or the right to write is gone, while it is open: says why. Later a tap on "Read only" says it again.
    let wrote = conn.may$.peek().write;
    offs.push(effect(() => {
      const { write, why } = conn.may$.value;
      if (wrote && !write && why) shell.say(why.say, 8_000);
      wrote = write;
    }));

    const people$ = signal<Here[]>([]);
    const readPeople = () => {
      const seen = new Map<string, Here>();
      for (const [client, state] of awareness.getStates()) {
        const u = state.user as Here | undefined;
        if (u?.id) seen.set(u.id, { id: u.id, name: u.name, me: u.id === user.id || client === awareness.clientID });
      }
      people$.value = [...seen.values()].sort((a, b) => Number(b.me) - Number(a.me));
    };
    awareness.on("change", readPeople);
    readPeople();

    /** Where somebody's words are while the service doesn't have them, for how long, and what they can do. */
    const told$ = computed((): { say: string; help?: Help } | null => {
      const until = words.until$.value, broken = words.broken$.value, state = save$.value, lasting = words.lasting$.value;
      // A browser that hasn't agreed to keep it may forget it sooner, so no day is named then.
      const day = (at: number) => (lasting ? ` until ${new Date(at).toLocaleDateString([], { month: "long", day: "numeric" })}` : "");
      // First, and in every state but saved: the only copy is on this page.
      if (until === "not" && state !== "saved" && state !== "partly") return { say: "What you typed isn’t saved, and this browser can’t keep it. Copy your text before you close this page." };
      // More than one person's share. The service says so, and that it goes on, by itself.
      if (conn.waits$.value && state === "saving") return { say: conn.waits$.value };
      if (typeof until === "number" && state === "offline") return { say: `Only in this browser${day(until)}. It’s saved as soon as you’re connected again.${lasting ? "" : " Do that soon, or copy your text."}` };
      if (typeof until === "number" && state === "reading") return { say: `What you typed here isn’t saved yet. It’s only in this browser${day(until)}, and goes in as soon as you may write here again.` };
      if (words.unread$.value) return { say: "This browser couldn’t check whether something you typed here earlier still waits to be saved.", help: { again: recover } };
      if (state === "partly" && broken) return { say: `Some of what you typed here earlier can’t be put back, because this browser has lost a piece of it. What’s left is only in this browser${day(broken.until)}:`, help: { left: broken.words } };
      return null;
    });
    const unsaved$ = computed(() => told$.value?.say ?? null), help$ = computed(() => told$.value?.help ?? null);

    const title$ = signal("");
    const readTitle = () => (title$.value = String(store.root?.props.title ?? ""));
    doc.spaceDoc.on("update", readTitle);
    readTitle();

    /** The page as it was right after an edit, read-only, in an editor of its own. */
    const openVersion = async (seq: string) => {
      const old = new TestWorkspace({ id: "version", idGenerator: nanoid, blobSources: { main: pictures } });
      old.storeExtensions = managers.store.get("store");
      old.meta.initialize();
      const was = old.createDoc(PAGE);
      Y.applyUpdate(was.spaceDoc, await smartsApi.version(smart.id, seq));
      const oldStore = was.getStore({ id: `${PAGE}:${seq}`, readonly: true });
      oldStore.load();
      last.push(() => { oldStore.dispose(); was.spaceDoc.destroy(); old.dispose(); old.doc.destroy(); });
      return { store: oldStore, editor: makeEditor(oldStore, null) };
    };

    /** Puts an old version back as one new edit, so nothing written since is lost from the history. */
    const restore = async (old: Store) => {
      await ws.docSync.waitForSynced();
      // From here to the end in one turn, so that nobody's edit falls in between, and it is all sent as one.
      const now = store.spaceDoc;
      const edit = backTo(old.spaceDoc, now);
      store.captureSync();
      // Applied as edits from elsewhere are, which is how the editor follows changes it didn't make; under this page's name, so that Undo takes it back.
      comments.keptThrough(() => Y.applyUpdate(now, edit, now.clientID));
      words.keep(now.guid, edit);
      store.captureSync();
      source.called.set(PAGE, "restore");
    };

    const long$ = signal<Place | null>(null);
    let measuring: ReturnType<typeof setTimeout> | undefined;
    const measure = () => {
      measuring = undefined;
      const length = lengthOf(doc.spaceDoc);
      long$.value = length >= LONG && length > (notNow.get(smart.id) ?? 0) * 1.25 ? middleOf(doc.spaceDoc) : null;
    };
    const grown = () => { measuring ??= setTimeout(measure, 1_000); };
    doc.spaceDoc.on("update", grown);
    offs.push(() => { doc.spaceDoc.off("update", grown); clearTimeout(measuring); });
    measure();

    /** Another document on this task, opened behind this page only to be written. */
    const make = async (title: string) => {
      const made = await smartsApi.makeBeside(smart, title);
      const its = new Connection(liveAddress(made.id), user.id);
      const behind = new TestWorkspace({ id: made.id, idGenerator: nanoid, docSources: { main: new LiveDocs(its) } });
      behind.storeExtensions = managers.store.get("store");
      const close = () => { behind.forceStop(); its.close(); behind.dispose(); behind.doc.destroy(); };
      const soon = async (work: Promise<unknown>) => {
        let late: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([work, new Promise((_, no) => { late = setTimeout(() => no(new Error("The second part couldn’t be saved. Nothing has changed here. Try again.")), SPLIT_MS); })]);
        } finally { clearTimeout(late); }
      };
      behind.start();
      try {
        await soon(behind.docSync.waitForLoadedRootDoc().then(() => seedOnce(behind, its, made)));
      } catch (err) { close(); throw err; }
      const second = behind.getDoc(PAGE)!;
      second.getStore({ id: PAGE }).dispose(); // no editor shows it: it needn't follow each line
      return { smart: made, page: second.spaceDoc, close, saved: () => soon(behind.docSync.waitForSynced().then(() => until(() => its.unsaved$.peek() === 0, look => its.unsaved$.subscribe(() => queueMicrotask(look))))) };
    };
    const splitHere = async (place: Place) => {
      const name = await split(place, {
        page: doc.spaceDoc, smart, title: title$.peek(), make,
        apply: edit => {
          store.captureSync();
          Y.applyUpdate(doc.spaceDoc, edit, doc.spaceDoc.clientID); // as in restore
          words.keep(doc.spaceDoc.guid, edit);
          store.captureSync();
        },
      });
      measure();
      return name;
    };
    // Words the browser hasn't given back yet belong to a line that is here now. In a part that has moved they would find none.
    const mayMove$ = computed(() => (words.unread$.value || words.waits$.value ? null : long$.value));
    const splitLater = () => { notNow.set(smart.id, lengthOf(doc.spaceDoc)); long$.value = null; };

    shell = new Shell(root, around, now);
    const live = await shell.open({ user, editor, comments, people$, save$, unsaved$, help$, may$: conn.may$, title$, history: () => smartsApi.history(smart.id), openVersion, restore, long$: mayMove$, split: splitHere, splitLater });
    if (closed) return;
    offs.push(effect(() => { if (conn.full$.value) shell.say(conn.full$.value, 60_000); }));
    // Not for a line that is gone for a moment, or a save that is on its way. Later a tap on the state says it again.
    let telling = false;
    offs.push(effect(() => {
      const told = unsaved$.value;
      if (!told) { telling = false; return; }
      const soon = setTimeout(() => { telling = true; void words.askToLast(); shell.say(told, help$.peek() ? 60_000 : 20_000); }, telling ? 0 : 2_000);
      return () => { clearTimeout(soon); shell.unsay(told); };
    }));
    if (IS_MOBILE) offs.push(keepLineInView(live));
    // The editor picks a cursor colour of its own as it starts; ours comes after.
    setTimeout(() => awareness.setLocalStateField("color", hue(user.id)), 150);
    root.dataset.ready = "";
  };

  run().catch((err: unknown) => {
    if (closed) return;
    console.error(err);
    shell.stop("This document can’t be opened", "Something went wrong on this page. Try again.", retry);
  });
  return {
    setView: next => {
      root.dataset.view = now = next;
      shell.setView(next);
    },
    close: () => {
      closed = true;
      for (const off of offs.splice(0).reverse()) off();
      delete root.dataset.ready;
      root.replaceChildren();
      for (const letGo of last.splice(0)) letGo();
    },
  };
}
