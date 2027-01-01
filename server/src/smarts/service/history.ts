// A document's history, read from the edit log the store already keeps: every
// saved edit, who made it and when. Nothing is written for it.
import * as Y from "yjs";

import { LARGEST_BYTES } from "./memory.ts";
import * as own from "./own.ts";
import type { SmartStore } from "./store.ts";

/** Edits closer together than this belong to one version. */
const GAP_MS = 5 * 60_000;
/** One version never covers more than this. */
const SPAN_MS = 30 * 60_000;
const PAGE_ROWS = 5_000;
/**
 * The page names an edit so that puts an old version back (client/src/main.ts, restore). What was stored right before
 * it, whoever wrote that and however late, is what it replaced: that ends a version, however soon this one came.
 */
const RESTORES = "restore:";

export type Version = { seq: string; from: string; to: string; edits: number; people: { id: string; name: string }[] };
type Building = Omit<Version, "people"> & { people: Set<string>; start: number; last: number };

export class History {
  private readonly store: SmartStore;

  constructor(store: SmartStore) {
    this.store = store;
  }

  async list(documentId: string, docId: string): Promise<Version[]> {
    const out: Building[] = [];
    for (let after = "0"; ; ) {
      const { rows } = await this.store.pool.query<{ seq: string; by: string; received_at: Date; restores: boolean }>(
        `select seq, coalesce(actor_user_id, 'agent:' || actor_agent_id, '') as by, received_at, op_id like '${RESTORES}%' as restores from smart_updates where document_id = $1 and part = $2 and seq > $3 order by seq limit ${PAGE_ROWS}`,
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
        if (r.by) v.people.add(r.by);
      }
      if (rows.length < PAGE_ROWS) break;
      after = rows.at(-1)!.seq;
    }
    const all = [...new Set(out.flatMap((v) => [...v.people]))], agents = all.filter((id) => id.startsWith("agent:"));
    const names = await this.store.namesOf(all.filter((id) => !id.startsWith("agent:")));
    if (agents.length) for (const [id, name] of Object.entries(await this.store.namesOfAgents(agents.map((id) => id.slice(6))))) names[`agent:${id}`] = name;
    return out.reverse().map(({ start: _s, last: _l, people, ...v }) => ({ ...v, people: [...people].map((id) => ({ id, name: names[id] ?? "Someone" })) }));
  }

  /** The document as it was right after edit `seq`, as one Yjs update. The log is put together a piece at a time. */
  async at(documentId: string, docId: string, seq: string): Promise<Uint8Array | null> {
    const { rows } = await this.store.pool.query<{ bytes: string | null }>("select sum(byte_size) as bytes from smart_updates where document_id = $1 and part = $2 and seq <= $3", [documentId, docId, seq]);
    if (rows[0].bytes === null) return null;
    return own.during(3 * Math.min(Number(rows[0].bytes), LARGEST_BYTES), async () => {
      let whole: Uint8Array | null = null;
      for await (const page of this.store.editsSince(documentId, docId, "0", seq)) whole = Y.mergeUpdates([...(whole ? [whole] : []), ...page.map((e) => e.update)]);
      return whole;
    });
  }
}
