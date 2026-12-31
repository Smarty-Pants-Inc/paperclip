import { Y } from "smarts-editor";

/**
 * What a person typed stays in this browser until the service has saved it,
 * also after the tab is closed. When they open the document again, it is put
 * back and sent. Kept by person and document, so nobody else gets it.
 *
 * It also outlives a sign-out, as every other only copy of something a person
 * has sent does (`lib/account-browser-data.ts`): it waits for the person who
 * typed it. After 30 days it goes, the next time anybody opens a living
 * document in this browser, whoever it belongs to and whichever document that is.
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

export class KeptWords {
  private readonly owner: string;
  /** Two tabs may have the document open. Each forgets only its own edits, and those it has put back itself. */
  private readonly tab = Math.random().toString(36).slice(2);
  private readonly putBack = new Set<number>();
  private readonly database = open();
  private last: Promise<unknown> = Promise.resolve();
  /** Edits that wait for one turn. They are written together, so a slow disk is never more than two turns behind the keyboard. */
  private batch: Row[] | null = null;

  constructor(person: string, smart: string) {
    this.owner = `${person}:${smart}`;
    this.database.catch(() => {}); // a browser that keeps nothing: the page works all the same
    void this.inTurn(async rows => {
      for (const key of await done(rows.index("at").getAllKeys(IDBKeyRange.upperBound(Date.now() - KEEP_MS)))) rows.delete(key);
    }, undefined);
  }

  /** One after another, in the order they were asked for. A failure costs only what it was about. */
  private inTurn<T>(work: (rows: IDBObjectStore) => Promise<T>, otherwise: T): Promise<T> {
    const next = this.last.then(async () => work((await this.database).transaction(TABLE, "readwrite").objectStore(TABLE))).catch(() => otherwise);
    this.last = next;
    return next;
  }

  keep(doc: string, data: Uint8Array) {
    const row: Row = { owner: this.owner, tab: this.tab, doc, data, at: Date.now() };
    if (this.batch) return void this.batch.push(row);
    const batch = this.batch = [row];
    void this.last.then(() => { if (this.batch === batch) this.batch = null; }); // its turn has come
    void this.inTurn(async rows => { await Promise.all(batch.map(one => done(rows.add(one)))); }, undefined);
  }

  /** Everything typed until now is saved. What is typed while this waits its turn comes after it, and stays. */
  saved() {
    this.batch = null;
    const putBack = new Set(this.putBack); // what is put back from here on isn't saved yet
    void this.inTurn(async rows => {
      for (const row of (await done(rows.index("owner").getAll(this.owner))) as Row[]) if (row.tab === this.tab || putBack.has(row.id!)) rows.delete(row.id!);
    }, undefined);
  }

  private mine(): Promise<Row[]> {
    return this.inTurn(async rows => (await done(rows.index("owner").getAll(this.owner))) as Row[], []);
  }

  /** Whether something was left behind last time. */
  async isWaiting() { return (await this.mine()).length > 0; }

  /** What was left behind last time, one edit for each part of the document. It is taken as put back into the page. */
  async left(): Promise<Map<string, Uint8Array>> {
    const all = await this.mine();
    const parts = new Map<string, Uint8Array[]>();
    for (const row of all) this.putBack.add(row.id!);
    for (const row of all) parts.set(row.doc, [...(parts.get(row.doc) ?? []), row.data]);
    return new Map([...parts].map(([doc, data]) => [doc, Y.mergeUpdates(data)]));
  }

  async close() {
    await this.last;
    (await this.database.catch(() => null))?.close();
  }
}
