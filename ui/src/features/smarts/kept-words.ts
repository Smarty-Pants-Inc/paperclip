import { computed, signal, Y } from "smarts-editor";

/**
 * What a person typed stays in this browser until the service has saved it,
 * also after the tab is closed. When they open the document again, it is put
 * back and sent. Kept by person and document, so nobody else gets it.
 *
 * It also outlives a sign-out, as every other only copy of something a person
 * has sent does (`lib/account-browser-data.ts`): it waits for the person who
 * typed it. What they left in a document goes 30 days after their last edit
 * there, all of it at once, because one edit may need the one before it. That
 * happens the next time anybody opens a living document in this browser. A
 * browser may forget it sooner, unless it has agreed to keep it (`lasting$`).
 */
const DATABASE = "paperclip-smarts", TABLE = "unsaved";
const KEEP_MS = 30 * 24 * 60 * 60 * 1000;
/** A browser that hasn't written an edit after this long may never do it. */
const SLOW_MS = 2_000;
type Row = { id?: number; owner: string; tab: string; doc: string; data: Uint8Array; at: number };

const done = <T>(request: IDBRequest<T>) => new Promise<T>((resolve, reject) => {
  request.onsuccess = () => resolve(request.result);
  request.onerror = () => reject(request.error);
});

async function open(): Promise<IDBDatabase> {
  const request = indexedDB.open(DATABASE, 1);
  request.onupgradeneeded = () => {
    const rows = request.result.createObjectStore(TABLE, { keyPath: "id", autoIncrement: true });
    rows.createIndex("owner", "owner");
    rows.createIndex("at", "at");
  };
  return done(request);
}

/** When a draft goes: 30 days after the last edit of it. */
const endOf = (rows: Row[]) => Math.max(...rows.map(row => row.at)) + KEEP_MS;

/** Each open page holds a lock of this name, which the browser lets go however the page ends. */
const lockOf = (tab: string) => `${DATABASE}:${tab}`;

/** Whether all of an edit is in a document: what it adds, and what it deletes. Yjs says nothing if a piece before it is missing. */
function holds(ydoc: Y.Doc, edit: Uint8Array): boolean {
  const has = (client: number, upTo: number) => Y.getState(ydoc.store, client) >= upTo;
  return [...Y.parseUpdateMeta(edit).to].every(([client, upTo]) => has(client, upTo))
    && [...Y.decodeUpdate(edit).ds.clients].every(([client, gone]) => gone.every(({ clock, len }) => has(client, clock + len)));
}

/** All the words in edits that can't be put back, so that their author can still read and copy them. Each text begins on a line of its own. */
const wordsIn = (rows: Row[]) =>
  rows.flatMap(row => Y.decodeUpdate(row.data).structs).map(one => (one instanceof Y.Item && one.content instanceof Y.ContentString ? (one.origin || one.rightOrigin ? "" : "\n") + one.content.str : "")).join("").trim();

export class KeptWords {
  /** Typed here, not saved, and the browser refused it or doesn't answer: this page is its only copy. Nothing that the browser does keep changes that. */
  readonly onlyHere$ = signal(false);
  /** Until when this browser keeps what was typed here, and what was found from before or from another tab. */
  private readonly typed$ = signal<number | null>(null);
  private readonly found$ = signal<number | null>(null);
  /** Until when this browser keeps what it has and the service hasn't saved yet. Null if nothing of that waits. */
  readonly until$ = computed(() => Math.max(this.typed$.value ?? 0, this.found$.value ?? 0) || null);
  /** What was left behind and can't be put back, because this browser has lost a piece of it. */
  readonly broken$ = signal<{ until: number; words: string } | null>(null);
  /** The browser didn't say whether something was left behind. That isn't the same as nothing. */
  readonly unread$ = signal(false);
  /** Something left behind may still have to go back into the page: until it was looked for, and while its author may only read. */
  readonly waits$ = signal(true);
  /** Whether the browser has agreed to keep it that long. Without that, Safari for one forgets it after a week away from the site. */
  readonly lasting$ = signal(false);
  private asked = false;
  private readonly owner: string;
  /** Two tabs may have the document open. Each forgets only its own edits, and those it has put back itself. */
  private readonly tab = Math.random().toString(36).slice(2);
  private readonly inPage = new Set<number>();
  private readonly over = new AbortController();
  /** The other pages with the same document that this one has heard of. */
  private readonly met = new Set<string>();
  private opened: Promise<IDBDatabase> | null = null;
  private last: Promise<unknown> = Promise.resolve();
  /** Edits that wait for one turn. They are written together, so a slow disk is never more than two turns behind the keyboard. */
  private batch: Row[] | null = null;
  /** Edits that the browser didn't take. They go along with the next ones, so that no piece is missing between them. */
  private refused: Row[] = [];
  /** Those, also while they are on their way once more, and those the browser is slow with. A new set from each save on: what comes too late for it is saved. */
  private lacking = new Set<Row>();

  constructor(person: string, smart: string) {
    this.owner = `${person}:${smart}`;
    void navigator.storage?.persisted?.().then(yes => { this.lasting$.value = yes; }, () => {});
    this.meetOthers();
    void this.inTurn(async rows => {
      const before = Date.now() - KEEP_MS;
      const old = (await done(rows.index("at").getAll(IDBKeyRange.upperBound(before)))) as Row[];
      for (const owner of new Set(old.map(row => row.owner))) {
        const draft = (await done(rows.index("owner").getAll(owner))) as Row[];
        if (draft.every(row => row.at <= before)) for (const row of draft) rows.delete(row.id!);
      }
    }, undefined);
  }

  /**
   * The same person may have the document open in another tab too, and close that one before its edits are saved.
   * So the pages tell each other that they are there, and those that are still open then look for what one has left.
   */
  private meetOthers() {
    const { signal } = this.over;
    navigator.locks?.request(lockOf(this.tab), { signal }, () => new Promise<void>(end => {
      const room = new BroadcastChannel(`${DATABASE}:${this.owner}`);
      room.onmessage = ({ data: { tab, isNew } }: MessageEvent<{ tab: string; isNew: boolean }>) => {
        if (isNew) room.postMessage({ tab: this.tab, isNew: false });
        this.lookAfter(tab);
      };
      room.postMessage({ tab: this.tab, isNew: true });
      signal.addEventListener("abort", () => { room.close(); end(); });
    })).catch(() => {}); // over before it began
  }

  /** Looks for what another page has left, as soon as that one is closed. */
  private lookAfter(tab: string) {
    if (this.met.has(tab)) return;
    this.met.add(tab);
    navigator.locks.request(lockOf(tab), { signal: this.over.signal }, () => {}).then(() => this.look(), () => {}); // refused once this page is over
  }

  /** Opened anew after a failure, or after the browser has closed it. */
  private database(): Promise<IDBDatabase> {
    return this.opened ??= open().then(database => {
      database.onclose = () => { this.opened = null; };
      return database;
    }).catch((err: unknown) => { this.opened = null; throw err; });
  }

  /** Asks the browser once to keep it for as long as we do. One may ask the person, so only when something is at stake. */
  async askToLast() {
    if (this.asked || this.lasting$.peek()) return;
    this.asked = true;
    this.lasting$.value = await navigator.storage?.persist?.().catch(() => false) ?? false;
  }

  /** One after another, in the order they were asked for. Each is over once the browser has written it. A failure costs only what it was about. */
  private inTurn<T>(work: (rows: IDBObjectStore) => Promise<T>, otherwise: T): Promise<T> {
    const next = this.last.then(async () => {
      const turn = (await this.database()).transaction(TABLE, "readwrite");
      const written = new Promise<void>((resolve, reject) => {
        turn.oncomplete = () => resolve();
        turn.onabort = () => reject(turn.error);
      });
      return (await Promise.all([work(turn.objectStore(TABLE)), written]))[0];
    }).catch(() => otherwise);
    this.last = next;
    return next;
  }

  keep(doc: string, data: Uint8Array) {
    const row: Row = { owner: this.owner, tab: this.tab, doc, data, at: Date.now() };
    if (this.batch) return void this.batch.push(row);
    const batch = this.batch = [...this.refused.splice(0), row], lacking = this.lacking;
    void this.last.then(() => { if (this.batch === batch) this.batch = null; }); // its turn has come
    const lack = () => {
      if (lacking !== this.lacking) return; // saved meanwhile
      for (const one of batch) lacking.add(one);
      this.onlyHere$.value = true;
    };
    const slow = setTimeout(lack, SLOW_MS);
    void this.inTurn(async rows => { await Promise.all(batch.map(one => done(rows.add(one)))); return true; }, false).then(kept => {
      clearTimeout(slow);
      if (lacking !== this.lacking) return;
      if (!kept) { this.refused.push(...batch); lack(); return; }
      for (const one of batch) lacking.delete(one);
      this.typed$.value = endOf(batch);
      this.onlyHere$.value = lacking.size > 0;
    });
  }

  /** Everything typed until now is saved. What is typed while this waits its turn comes after it, and stays. */
  saved() {
    this.batch = null;
    this.refused = [];
    this.lacking = new Set();
    this.onlyHere$.value = false;
    this.typed$.value = this.found$.value = null;
    const inPage = new Set(this.inPage); // what is put back from here on isn't saved yet
    void this.inTurn(async rows => {
      for (const row of (await done(rows.index("owner").getAll(this.owner))) as Row[]) if (row.tab === this.tab || inPage.has(row.id!)) rows.delete(row.id!);
    }, undefined);
  }

  /** What was left behind last time. Null if the browser couldn't read it. */
  private async left(): Promise<Row[] | null> {
    const rows = await this.inTurn<Row[] | null>(async all => (await done(all.index("owner").getAll(this.owner))) as Row[], null);
    this.unread$.value = !rows;
    return rows && rows.filter(row => row.tab !== this.tab);
  }

  /** Only looks whether something was left behind. If so it waits, until its author may write and it is put back. */
  async look() {
    const rows = await this.left();
    if (rows) this.found$.value = rows.length ? endOf(rows) : null;
    this.waits$.value = !rows || rows.length > 0;
  }

  /**
   * Puts what was left behind last time back into the parts of the document. Only what is whole there counts as put back,
   * and only that is forgotten once it is saved. The rest stays in this browser until its time is over.
   */
  async putBack(parts: Map<string, Y.Doc>) {
    const rows = await this.left(), broken: Row[] = [];
    if (!rows) { this.waits$.value = false; return; } // `unread$` says so, until it is tried again
    // Asked after the rows were read: a page that is closed from here on is looked after once more.
    const open = new Set((await navigator.locks?.query())?.held?.map(lock => lock.name));
    /** What can't go in. A page that is still open has the missing piece itself, and sends both. */
    const lacksPiece = (row: Row) => { if (open.has(lockOf(row.tab))) this.lookAfter(row.tab); else broken.push(row); };
    for (const part of new Set(rows.map(row => row.doc))) {
      const edits = rows.filter(row => row.doc === part), ydoc = parts.get(part);
      if (!ydoc) { edits.forEach(lacksPiece); continue; }
      // On a copy first: an edit without the one before it would hang in the page unseen, and go on to the service like that.
      const copy = new Y.Doc();
      for (const data of [Y.encodeStateAsUpdate(ydoc), ...edits.map(row => row.data)]) Y.applyUpdate(copy, data);
      const whole = edits.filter(row => holds(copy, row.data));
      copy.destroy();
      if (whole.length) Y.applyUpdate(ydoc, Y.mergeUpdates(whole.map(row => row.data)), "kept words");
      for (const row of edits) {
        if (holds(ydoc, row.data)) this.inPage.add(row.id!);
        else lacksPiece(row);
      }
    }
    this.found$.value = rows.some(row => this.inPage.has(row.id!)) ? endOf(rows) : null;
    this.broken$.value = broken.length ? { until: endOf(broken), words: wordsIn(broken) } : null;
    this.waits$.value = false;
  }

  async close() {
    await this.last;
    this.over.abort();
    (await this.opened?.catch(() => null))?.close();
  }
}
