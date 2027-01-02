// A document's history, read from the edit log the store already keeps: every
// saved edit, who made it and when. Nothing is written for it.
import * as memory from "./memory.ts";
import * as own from "./own.ts";
import type { SmartStore } from "./store.ts";

/** Edits closer together than this belong to one version. */
const GAP_MS = 5 * 60_000;
/** One version never covers more than this. */
const SPAN_MS = 30 * 60_000;
/** So many earlier versions are put together or on their way at once. It leaves room beside them for finished versions (own.ts). */
const AT_ONCE = 2;

export type Version = { seq: string; from: string; to: string; edits: number; people: { id: string; name: string }[] };
type Building = Omit<Version, "people"> & { people: Set<string>; start: number; last: number };

export class History {
  private readonly store: SmartStore;
  private busy = 0;
  private readonly line: (() => void)[] = [];

  constructor(store: SmartStore) {
    this.store = store;
  }

  private async inTurn(fn: () => Promise<void>) {
    if (this.busy >= AT_ONCE) await new Promise<void>((go) => this.line.push(go));
    else this.busy += 1;
    try {
      await fn();
    } finally {
      const go = this.line.shift();
      if (go) go();
      else this.busy -= 1;
    }
  }

  async list(documentId: string, docId: string): Promise<Version[]> {
    const out: Building[] = [];
    for await (const rows of this.store.edits(documentId, docId)) {
      for (const r of rows) {
        const at = r.received_at.getTime();
        let v = out.at(-1);
        // What an older version replaced ends a version, however soon that one came back.
        if (!v || at - v.last > GAP_MS || at - v.start > SPAN_MS || r.restores) {
          v = { seq: r.seq, from: r.received_at.toISOString(), to: "", edits: 0, people: new Set(), start: at, last: at };
          out.push(v);
        }
        v.seq = r.seq;
        v.to = r.received_at.toISOString();
        v.last = at;
        v.edits += 1;
        v.people.add(r.actor_user_id);
      }
    }
    const names = await this.store.namesOf([...new Set(out.flatMap((v) => [...v.people]))]);
    return out.reverse().map(({ start: _s, last: _l, people, ...v }) => ({ ...v, people: [...people].map((id) => ({ id, name: names[id] ?? "Someone" })) }));
  }

  /**
   * Hands over the document as it was right after edit `seq`, as one Yjs update; null if there was none. It is put together
   * a piece at a time, and the next one waits until this has left (`send`), or whoever asked has gone.
   */
  async at(documentId: string, docId: string, seq: string, { send, gone }: { send: (state: Uint8Array | null) => Promise<void>; gone: () => boolean }): Promise<void> {
    const from = await this.store.before(documentId, docId, seq);
    if (!from) return send(null);
    await this.inTurn(() => own.during(3 * Math.min(from.bytes, memory.LARGEST_BYTES), async () => {
      if (gone()) return;
      const whole = await this.store.at(documentId, docId, seq, gone);
      if (!gone()) await send(whole);
    }));
  }
}
