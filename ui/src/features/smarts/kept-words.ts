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
 * happens the next time anybody opens a living document in this browser.
 */
const DATABASE = "paperclip-smarts", TABLE = "unsaved";
const KEEP_MS = 30 * 24 * 60 * 60 * 1000;
type Row = { id?: number; owner: string; tab: string; doc: string; data: Uint8Array; at: number };

const done = <T>(request: IDBRequest<T>) => new Promise<T>((resolve, reject) => {
  request.onsuccess = () => resolve(request.result);
  request.onerror = () => reject(request.error);
});

function open(): Promise<IDBDatabase> {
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

/** The words in edits that can't be put back, so that their author can still read and copy them. */
const wordsIn = (rows: Row[]) =>
  rows.flatMap(row => Y.decodeUpdate(row.data).structs).map(one => (one instanceof Y.Item && one.content instanceof Y.ContentString ? one.content.str : "")).join("").trim().slice(0, 300);

export class KeptWords {
  /** Until when this browser keeps what the service hasn't saved yet. "not" if it can't keep it, null if nothing waits. */
  readonly until$ = signal<number | "not" | null>(null);
  /** What was left behind and can't be put back, because this browser has lost a piece of it. */
  readonly broken$ = signal<{ until: number; words: string } | null>(null);
  private readonly owner: string;
  /** Two tabs may have the document open. Each forgets only its own edits, and those it has put back itself. */
  private readonly tab = Math.random().toString(36).slice(2);
  private readonly inPage = new Set<number>();
  private readonly database = open();
  private last: Promise<unknown> = Promise.resolve();
  /** Edits that wait for one turn. They are written together, so a slow disk is never more than two turns behind the keyboard. */
  private batch: Row[] | null = null;
  /** Edits that the browser didn't take. They go along with the next ones, so that no piece is missing between them. */
  private refused: Row[] = [];

  constructor(person: string, smart: string) {
    this.owner = `${person}:${smart}`;
    this.database.catch(() => {}); // a browser that keeps nothing: the page works all the same
    void this.inTurn(async rows => {
      const before = Date.now() - KEEP_MS;
      const old = (await done(rows.index("at").getAll(IDBKeyRange.upperBound(before)))) as Row[];
      for (const owner of new Set(old.map(row => row.owner))) {
        const draft = (await done(rows.index("owner").getAll(owner))) as Row[];
        if (draft.every(row => row.at <= before)) for (const row of draft) rows.delete(row.id!);
      }
    }, undefined);
  }

  /** One after another, in the order they were asked for. Each is over once the browser has written it. A failure costs only what it was about. */
  private inTurn<T>(work: (rows: IDBObjectStore) => Promise<T>, otherwise: T): Promise<T> {
    const next = this.last.then(async () => {
      const turn = (await this.database).transaction(TABLE, "readwrite");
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

  private async left(): Promise<Row[]> {
    const rows = await this.inTurn(async all => (await done(all.index("owner").getAll(this.owner))) as Row[], []);
    return rows.filter(row => row.tab !== this.tab);
  }

  /** Whether something was left behind last time. */
  async isWaiting() {
    const rows = await this.left();
    if (rows.length) this.until$.value = endOf(rows);
    return rows.length > 0;
  }

  /**
   * Puts what was left behind last time back into the parts of the document. Only what is whole there counts as put back,
   * and only that is forgotten once it is saved. The rest stays in this browser until its time is over.
   */
  async putBack(parts: Map<string, Y.Doc>) {
    const rows = await this.left(), broken: Row[] = [];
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
  }

  async close() {
    await this.last;
    (await this.database.catch(() => null))?.close();
  }
}
