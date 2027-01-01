import { type Awareness, type AwarenessChanges, type AwarenessSource, awarenessProtocol, type BlobSource, type DocSource, Y } from "smarts-editor";

import { type Connection, fromBase64, Refused, toBase64 } from "./connection";
import { type Smart, smartsApi } from "./smarts-api";

type Deletions = ReturnType<typeof Y.decodeUpdate>["ds"];
/** Whether `some` deletes nothing that `all` doesn't delete too. */
function within(some: Deletions, all: Deletions): boolean {
  for (const [client, items] of some.clients) {
    const joined: { from: number; to: number }[] = [];
    for (const { clock, len } of [...(all.clients.get(client) ?? [])].sort((a, b) => a.clock - b.clock)) {
      const last = joined.at(-1);
      if (last && clock <= last.to) last.to = Math.max(last.to, clock + len);
      else joined.push({ from: clock, to: clock + len });
    }
    let i = 0; // both in order
    for (const { clock, len } of [...items].sort((a, b) => a.clock - b.clock)) {
      while (i < joined.length && joined[i]!.to < clock + len) i++;
      if (i === joined.length || joined[i]!.from > clock) return false;
    }
  }
  return true;
}

/**
 * The editor's sync waits for each push, so a push resolves only when the
 * service says that the edit is saved. After a lost connection the editor asks
 * what the service has and sends what it lacks.
 */
export class LiveDocs implements DocSource {
  name = "smarts";
  private count = 0;
  private readonly session = Math.random().toString(36).slice(2, 10);
  /**
   * What the service last sent of a document with deletions in it, until the first push after it. That push always
   * carries every deletion of the document, and would otherwise be saved as an edit by whoever only opened it.
   */
  private readonly given = new Map<string, Uint8Array>();

  constructor(private readonly conn: Connection) {}

  async pull(docId: string, state: Uint8Array) {
    await this.conn.ensureOpen();
    const res = await this.conn.pull({ t: "pull", doc: docId, sv: toBase64(state), parts: true });
    const more = (res.more as string[] | undefined) ?? [];
    const data = more.length ? Y.mergeUpdates([fromBase64(res.data), ...more.map(fromBase64)]) : fromBase64(res.data);
    // An update ends with its deletions: a single zero if there are none.
    if (data[data.length - 1] !== 0) this.given.set(docId, data);
    else this.given.delete(docId);
    return { data, state: res.sv === null ? Y.encodeStateVectorFromUpdate(data) : fromBase64(res.sv) };
  }

  /** `called`: what the history knows it by. */
  private edit(docId: string, data: Uint8Array, called = "") {
    return { t: "push", doc: docId, op: `${called}${this.session}:${++this.count}`, data: toBase64(data) };
  }

  async push(docId: string, data: Uint8Array) {
    const given = this.given.get(docId);
    this.given.delete(docId);
    if (given) {
      const { structs, ds } = Y.decodeUpdate(data);
      if (structs.length === 0 && within(ds, Y.decodeUpdate(given).ds)) return; // nothing of this page's own
    }
    await this.conn.ensureOpen();
    this.conn.unsaved$.value += 1;
    try {
      const msg = this.edit(docId, data);
      for (;;) {
        try {
          await this.conn.request(msg);
          return;
        } catch (err) {
          // No room just now, or no right to write: the edit stays here, counted as not saved, and goes again when that changes.
          if (!(err instanceof Refused) || !["no-room", "locked", "read-only"].includes(err.code)) throw err;
          if (err.code === "no-room") this.conn.room$.value = false;
          else if (this.conn.may$.peek().write) this.conn.may$.value = { read: true, write: false, why: { code: err.code, say: err.say ?? "You can’t change this document just now." } };
          await this.conn.untilWritable();
        }
      }
    } finally {
      this.conn.unsaved$.value -= 1;
    }
  }

  /**
   * Has an older version's edit saved, before anybody sees it here. Rejects, in words for the person, if it isn't saved or
   * that isn't certain. It is never kept and sent again: it would come later, over what somebody has written meanwhile.
   */
  async restore(docId: string, data: Uint8Array) {
    const full = this.conn.full$.peek();
    this.conn.unsaved$.value += 1;
    try {
      await this.conn.request(this.edit(docId, data, "restore:"));
    } catch (err) {
      if (!(err instanceof Refused) || err.code === "store unavailable") throw new Error("The connection broke at that moment, so it isn’t certain whether that version came back. You’ll see it here once you’re back online.");
      this.conn.full$.value = full; // nothing of this page waits to be saved because of it
      throw new Error(err.code === "no-room" ? "Too many documents are open just now, so nothing was restored. Try again in a minute."
        : err.code === "too-large" ? "With that version this document would be too large, so nothing was restored." : err.say ?? "Nothing was restored. Try again.");
    } finally {
      this.conn.unsaved$.value -= 1;
    }
  }

  /**
   * Makes a change that touches several documents, and sends its edits in one message, so that a comment is never saved
   * without its mark. The editor's own sync sends them once more, one by one; the service knows them by then.
   */
  together(docs: Y.Doc[], change: () => void) {
    const edits: { id: string; data: Uint8Array }[] = [];
    const offs = docs.map(doc => {
      const note = (data: Uint8Array) => void edits.push({ id: doc.guid, data });
      doc.on("update", note);
      return () => doc.off("update", note);
    });
    try { change(); } finally { offs.forEach(off => off()); }
    const byDoc = new Map<string, Uint8Array[]>();
    for (const { id, data } of edits) byDoc.set(id, [...(byDoc.get(id) ?? []), data]);
    if (byDoc.size < 2 || !this.conn.isOpen) return;
    this.conn.together([...byDoc].map(([id, data]) => this.edit(id, Y.mergeUpdates(data)))).catch(() => {});
  }

  async subscribe(cb: (docId: string, data: Uint8Array) => void, disconnect: (reason: string) => void) {
    await this.conn.ensureOpen();
    const offs = [
      this.conn.onMessage(msg => { if (msg.t === "update") cb(String(msg.doc), fromBase64(msg.data)); }),
      this.conn.onClose(() => disconnect("network-error")),
    ];
    return () => offs.forEach(off => off());
  }
}

export class LivePeople implements AwarenessSource {
  private awareness: Awareness | null = null;
  private readonly offs: (() => void)[] = [];

  constructor(private readonly conn: Connection) {}

  private tell() {
    const mine = this.awareness!;
    this.conn.send({ t: "aw", data: toBase64(awarenessProtocol.encodeAwarenessUpdate(mine, [mine.clientID])) });
  }

  private readonly onLocal = ({ added, updated, removed }: AwarenessChanges, origin: unknown) => {
    if (origin !== "remote" && this.awareness && [...added, ...updated, ...removed].includes(this.awareness.clientID)) this.tell();
  };

  connect(awareness: Awareness) {
    this.awareness = awareness;
    awareness.on("update", this.onLocal);
    this.offs.push(
      this.conn.onMessage(msg => { if (msg.t === "aw") awarenessProtocol.applyAwarenessUpdate(awareness, fromBase64(msg.data), "remote"); }),
      this.conn.onOpen(() => this.tell()),
      // While disconnected, nobody else is shown as here: their cursors would be old.
      this.conn.onClose(() => {
        const others = [...awareness.getStates().keys()].filter(id => id !== awareness.clientID);
        if (others.length) awarenessProtocol.removeAwarenessStates(awareness, others, "remote");
      }),
    );
  }

  disconnect() {
    this.awareness?.off("update", this.onLocal);
    this.offs.splice(0).forEach(off => off());
  }
}

/** Pictures are the task's own attachments; the service only knows which one the editor means. */
export class Pictures implements BlobSource {
  name = "smarts-pictures";
  readonly = false;
  constructor(private readonly smart: Smart, private readonly failed: (words: string) => void) {}
  async get(key: string) {
    return smartsApi.picture(this.smart.id, key).catch(() => null);
  }
  async set(key: string, value: Blob) {
    try { await smartsApi.savePicture(this.smart, key, value); }
    catch (err) {
      this.failed(`The picture isn’t saved: ${(err as Error).message}`);
      throw err;
    }
    return key;
  }
  async delete() {}
  async list() { return []; }
}
