import { signal, Y } from "smarts-editor";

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
  /** Until when this browser keeps what the service hasn't saved yet. "not" if it can't keep it, null if nothing waits. */
  readonly until$ = signal<number | "not" | null>(null);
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
  private opened: Promise<IDBDatabase> | null = null;
  private last: Promise<unknown> = Promise.resolve();
  /** Edits that wait for one turn. They are written together, so a slow disk is never more than two turns behind the keyboard. */
  private batch: Row[] | null = null;
  /** Edits that the browser didn't take. They go along with the next ones, so that no piece is missing between them. */
  private refused: Row[] = [];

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
   * The same person may have the document open in another tab too, and close that one before its edits are saved. So each
   * page holds a lock, which the browser lets go however the page ends, and those that are still open then look for what it left.
   */
  private meetOthers() {
    const { signal } = this.over, lockOf = (tab: string) => `${DATABASE}:${tab}`, met = new Set<string>();
    navigator.locks?.request(lockOf(this.tab), { signal }, () => new Promise<void>(end => {
      const room = new BroadcastChannel(`${DATABASE}:${this.owner}`);
      room.onmessage = ({ data: { tab, isNew } }: MessageEvent<{ tab: string; isNew: boolean }>) => {
        if (isNew) room.postMessage({ tab: this.tab, isNew: false });
        if (met.has(tab)) return;
        met.add(tab);
        navigator.locks.request(lockOf(tab), { signal }, () => {}).then(() => this.look(), () => {}); // refused once this page is over
      };
      room.postMessage({ tab: this.tab, isNew: true });
      signal.addEventListener("abort", () => { room.close(); end(); });
    })).catch(() => {}); // over before it began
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
    const batch = this.batch = [...this.refused.splice(0), row];
    void this.last.then(() => { if (this.batch === batch) this.batch = null; }); // its turn has come
    void this.inTurn(async rows => { await Promise.all(batch.map(one => done(rows.add(one)))); return true; }, false).then(kept => {
      if (!kept) this.refused.push(...batch);
      this.until$.value = this.refused.length ? "not" : endOf(batch);
    });
  }

  /** Everything typed until now is saved. What is typed while this waits its turn comes after it, and stays. */
  saved() {
    this.batch = null;
    this.refused = [];
    const inPage = new Set(this.inPage); // what is put back from here on isn't saved yet
    void this.inTurn(async rows => {
      for (const row of (await done(rows.index("owner").getAll(this.owner))) as Row[]) if (row.tab === this.tab || inPage.has(row.id!)) rows.delete(row.id!);
    }, undefined).then(() => { this.until$.value = null; });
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
    if (rows?.length) this.until$.value = endOf(rows);
    this.waits$.value = !rows || rows.length > 0;
  }

  /**
   * Puts what was left behind last time back into the parts of the document. Only what is whole there counts as put back,
   * and only that is forgotten once it is saved. The rest stays in this browser until its time is over.
   */
  async putBack(parts: Map<string, Y.Doc>) {
    const rows = await this.left(), broken: Row[] = [];
    if (!rows) { this.waits$.value = false; return; } // `unread$` says so, until it is tried again
    for (const part of new Set(rows.map(row => row.doc))) {
      const edits = rows.filter(row => row.doc === part), ydoc = parts.get(part);
      if (!ydoc) { broken.push(...edits); continue; }
      // On a copy first: an edit without the one before it would hang in the page unseen, and go on to the service like that.
      const copy = new Y.Doc();
      for (const data of [Y.encodeStateAsUpdate(ydoc), ...edits.map(row => row.data)]) Y.applyUpdate(copy, data);
      const whole = edits.filter(row => holds(copy, row.data));
      copy.destroy();
      if (whole.length) Y.applyUpdate(ydoc, Y.mergeUpdates(whole.map(row => row.data)), "kept words");
      for (const row of edits) {
        if (holds(ydoc, row.data)) this.inPage.add(row.id!);
        else broken.push(row);
      }
    }
    if (rows.length > broken.length) this.until$.value = endOf(rows);
    this.broken$.value = broken.length ? { until: endOf(broken), words: wordsIn(broken) } : null;
    this.waits$.value = false;
  }

  async close() {
    await this.last;
    this.over.abort();
    (await this.opened?.catch(() => null))?.close();
  }
}
