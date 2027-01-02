// A document's history, read from the edit log the store already keeps: every
// saved edit, who made it and when. Nothing is written for it.

import * as memory from "./memory.ts";
import { mergedInTurns } from "./merge.ts";
import * as own from "./own.ts";
import type { SmartStore } from "./store.ts";

/** Edits closer together than this belong to one version. */
const GAP_MS = 5 * 60_000;
/** One version never covers more than this. */
const SPAN_MS = 30 * 60_000;
const PAGE_ROWS = 5_000;
/** So many earlier versions are put together or on their way at once. It leaves room beside them for finished versions (own.ts). */
const AT_ONCE = 2;
/**
 * The page names an edit so that puts an old version back (client/src/main.ts, restore). What was stored right before
 * it, whoever wrote that and however late, is what it replaced: that ends a version, however soon this one came.
 */
const RESTORES = "restore:";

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
    for (let after = "0"; ; ) {
      const { rows } = await this.store.pool.query<{ seq: string; actor_user_id: string; received_at: Date; restores: boolean }>(
        `select seq, actor_user_id, received_at, op_id like '${RESTORES}%' as restores from smart_updates where document_id = $1 and part = $2 and seq > $3 order by seq limit ${PAGE_ROWS}`,
        [documentId, docId, after],
      );
      for (const r of rows) {
        const at = r.received_at.getTime();
        let v = out.at(-1);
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
      if (rows.length < PAGE_ROWS) break;
      after = rows.at(-1)!.seq;
    }
    const names = await this.store.namesOf([...new Set(out.flatMap((v) => [...v.people]))]);
    return out.reverse().map(({ start: _s, last: _l, people, ...v }) => ({ ...v, people: [...people].map((id) => ({ id, name: names[id] ?? "Someone" })) }));
  }

  /**
   * Hands over the document as it was right after edit `seq`, as one Yjs update; null if there was none. The log is put
   * together a piece at a time, and the next one waits until this has left (`send`), or whoever asked has gone.
   */
  async at(documentId: string, docId: string, seq: string, { send, gone }: { send: (state: Uint8Array | null) => Promise<void>; gone: () => boolean }): Promise<void> {
    const { rows } = await this.store.pool.query<{ bytes: string | null }>("select sum(byte_size) as bytes from smart_updates where document_id = $1 and part = $2 and seq <= $3", [documentId, docId, seq]);
    if (rows[0].bytes === null) return send(null);
    await this.inTurn(() => own.during(3 * Math.min(Number(rows[0].bytes), memory.LARGEST_BYTES), async () => {
      let whole: Uint8Array | null = null;
      if (gone()) return;
      for await (const page of this.store.editsSince(documentId, docId, "0", seq)) {
        if (gone()) return;
        whole = await mergedInTurns([...(whole ? [whole] : []), ...page.map((e) => e.update)]);
        memory.traffic(4 * page.reduce((n, e) => n + e.update.byteLength, 0) + whole.byteLength);
      }
      await send(whole);
    }));
  }
}
