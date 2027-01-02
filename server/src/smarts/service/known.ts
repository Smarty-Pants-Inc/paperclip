// What the edit log holds of one document, by author: enough to say whether an
// edit brings anything new, and what a returning person lacks, without the
// document itself.
import * as Y from "yjs";

/** Deletions beyond this many bytes are not kept here: an edit that deletes is then stored even if it brings nothing new. */
const DELETES_LIMIT = 64 * 1024;

/** An update ends with its deletions: a single zero if there are none (a range's length, the last thing otherwise, is never zero). */
export const deletesNothing = (update: Uint8Array) => update[update.byteLength - 1] === 0;

/** Whether somebody with state `sv` has everything a copy with state `of` holds, deletions aside. */
export function reaches(sv: Uint8Array, of: Uint8Array): boolean {
  const mine = Y.decodeStateVector(sv);
  for (const [client, clock] of Y.decodeStateVector(of)) if ((mine.get(client) ?? 0) < clock) return false;
  return true;
}

export class Known {
  private readonly have: Map<number, number>;
  /** Deleted ranges [from, to) by author, sorted and joined when asked; null: too many to keep. */
  private deleted: Map<number, { ranges: [number, number][]; sorted: boolean }> | null = new Map();

  constructor(sv: Uint8Array | null = null, deletes: Uint8Array | null = null) {
    this.have = sv ? Y.decodeStateVector(sv) : new Map();
    if (deletes && deletes.byteLength > DELETES_LIMIT) this.deleted = null;
    else if (deletes) this.addDeletes(deletes);
  }

  /** About what this record takes in memory. */
  get bytes(): number {
    let entries = this.have.size;
    for (const d of this.deleted?.values() ?? []) entries += 1 + d.ranges.length;
    return entries * 72;
  }

  stateVector(): Uint8Array {
    return Y.encodeStateVector(this.have);
  }

  /**
   * Counts a stored edit in. What arrived before the part it follows is not
   * counted: that errs towards storing twice. An edit put together from several
   * can have such a gap inside it (a Skip), so its parts are looked at one by
   * one: its first and last clock alone would count the gap as stored.
   */
  add(update: Uint8Array) {
    for (const s of Y.decodeUpdate(update).structs) {
      if (s instanceof Y.Skip) continue;
      const have = this.have.get(s.id.client) ?? 0;
      if (s.id.clock <= have && s.id.clock + s.length > have) this.have.set(s.id.client, s.id.clock + s.length);
    }
    if (!deletesNothing(update)) this.addDeletes(update);
  }

  /** True if every part of this edit is stored already. */
  covers(update: Uint8Array): boolean {
    for (const [client, clock] of Y.parseUpdateMeta(update).to) if ((this.have.get(client) ?? 0) < clock) return false;
    if (deletesNothing(update)) return true;
    if (!this.deleted) return false;
    for (const [client, items] of Y.decodeUpdate(update).ds.clients) {
      const known = this.deleted.get(client);
      if (!known) return false;
      if (!known.sorted) join(known);
      for (const { clock, len } of items) if (!within(known.ranges, clock, clock + len)) return false;
    }
    return true;
  }

  private addDeletes(update: Uint8Array) {
    if (!this.deleted) return;
    for (const [client, items] of Y.decodeUpdate(update).ds.clients) {
      let known = this.deleted.get(client);
      if (!known) this.deleted.set(client, (known = { ranges: [], sorted: true }));
      for (const { clock, len } of items) known.ranges.push([clock, clock + len]);
      known.sorted = false;
      if (known.ranges.length > DELETES_LIMIT / 4) {
        join(known);
        if (known.ranges.length > DELETES_LIMIT / 4) return void (this.deleted = null);
      }
    }
  }
}

function join(known: { ranges: [number, number][]; sorted: boolean }) {
  const out: [number, number][] = [];
  for (const r of known.ranges.sort((a, b) => a[0] - b[0])) {
    const last = out.at(-1);
    if (last && r[0] <= last[1]) last[1] = Math.max(last[1], r[1]);
    else out.push([r[0], r[1]]);
  }
  known.ranges = out;
  known.sorted = true;
}

function within(ranges: [number, number][], from: number, to: number): boolean {
  let lo = 0;
  let hi = ranges.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (ranges[mid][0] <= from) lo = mid + 1;
    else hi = mid;
  }
  return lo > 0 && ranges[lo - 1][1] >= to;
}
